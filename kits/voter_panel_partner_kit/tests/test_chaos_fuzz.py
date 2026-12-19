"""Adversarial differencing-attack oracle & 100-trial chaos fuzz suite for Partner Kit.

Covers Suites F1-F5:
- F1: Attack A slack stealing (5 variants, including P0-A suppression_role oracle regression
      and 2D-slice back-suppression).
- F2: Attack B cross-2D lower-bound union + rate-inversion protection.
- F3: Attack C Utah MN2 protected-voter external-total differencing (5 cases, including
      P0-B exact-leak shield, BOOL_OR conflicts, tiny county blackout, and n_prot=10 vs 11).
- F4: 100-trial deterministic (seed=20261219) randomized sparse-county fuzzing across all
      15 age bands, 5 party buckets, 7 race groups, core + removed_to_* + t1_entrants cohorts,
      and n_prot in {0, 1, 2, 5, 10, 11, 15} (plus 10 full end-to-end DuckDB export trials).
- F5: Cross-repo handshake with companions.state_admin.voter_panel_agg_ingest and ODCS v3.2.0
      dim_county_2022 parity (clean ingest + 6 tampered fail-closed drills).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
from typing import Any

import export_partner_churn as kit
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ALL_15_AGE_BANDS: tuple[str, ...] = (
    "18-19",
    "20-24",
    "25-29",
    "30-34",
    "35-39",
    "40-44",
    "45-49",
    "50-54",
    "55-59",
    "60-64",
    "65-69",
    "70-74",
    "75-79",
    "80-84",
    "85+",
)

AGE_BAND_TO_SAMPLE_AGE: dict[str, int] = {
    "18-19": 19,
    "20-24": 22,
    "25-29": 27,
    "30-34": 32,
    "35-39": 37,
    "40-44": 42,
    "45-49": 47,
    "50-54": 52,
    "55-59": 57,
    "60-64": 62,
    "65-69": 67,
    "70-74": 72,
    "75-79": 77,
    "80-84": 82,
    "85+": 86,
}

ALL_5_PARTIES: tuple[str, ...] = ("DEM", "REP", "UNA", "OTH", "UNK")

ALL_7_RACES: tuple[str, ...] = (
    "WHITE",
    "BLACK",
    "HISPANIC",
    "ASIAN_PI",
    "AIAN",
    "MULTIRACIAL",
    "UNKNOWN",
)

RACE_TO_NC_CODES: dict[str, tuple[str, str]] = {
    "WHITE": ("W", "NL"),
    "BLACK": ("B", "NL"),
    "HISPANIC": ("W", "HL"),
    "ASIAN_PI": ("A", "NL"),
    "AIAN": ("I", "NL"),
    "MULTIRACIAL": ("M", "NL"),
    "UNKNOWN": ("U", "NL"),
}


@dataclass(frozen=True)
class AdversaryReport:
    """Violations discovered by the blind on-disk algebraic LP/bound adversary."""

    violations: tuple[str, ...]
    exact_recoveries: tuple[str, ...]
    tight_upper_bounds: tuple[str, ...]
    mn2_leaks: tuple[str, ...]
    role_oracle_violations: tuple[str, ...]

    @property
    def is_clean(self) -> bool:
        return not (
            self.violations
            or self.exact_recoveries
            or self.tight_upper_bounds
            or self.mn2_leaks
            or self.role_oracle_violations
        )


def _materialize_plan_rows(
    t1_counts: Mapping[tuple[str, str, str], int],
    td_counts: Mapping[str, Mapping[tuple[str, str, str, str], int]],
    county_t0_totals: Mapping[str, int],
    plan: kit.SuppressionPlan,
    *,
    min_k: int = kit.DEFAULT_MIN_CELL_K,
) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """Project an in-memory SuppressionPlan into exact on-disk row shapes (coarsened roles)."""

    def _safe_total(county: str) -> int | None:
        if county in plan.suppressed_county_t0_totals:
            return None
        tot = county_t0_totals.get(county, 0)
        return tot if tot >= min_k else None

    def _safe_rate(cohort: str, cnt: int | None, tot: int | None) -> float | None:
        if cohort != "t0_panel" or cnt is None or tot is None or tot <= 0:
            return None
        return float(cnt) / float(tot)

    t1_rows: list[dict[str, Any]] = []
    for (county, cohort, trans), exact_cnt in sorted(t1_counts.items()):
        if cohort == "t0_panel" and county in plan.blackout_t0_counties:
            continue
        role = plan.t1_roles.get((county, cohort, trans), "none")
        is_supp = role != "none"
        pub_cnt = None if is_supp else exact_cnt
        pub_tot = _safe_total(county)
        t1_rows.append(
            {
                "county_fips_2022": county,
                "cohort_group": cohort,
                "status_transition": trans,
                "voter_count": pub_cnt,
                "is_suppressed": is_supp,
                "suppression_role": "suppressed" if is_supp else "none",
                "county_t0_total": pub_tot,
                "voter_churn_rate": _safe_rate(cohort, pub_cnt, pub_tot),
            }
        )

    dim_col_map = {
        "age": "age_band_5yr",
        "party": "party_bucket",
        "race": "self_reported_race",
    }
    td_rows: dict[str, list[dict[str, Any]]] = {}
    for dim_key, counts_d in td_counts.items():
        dim_col = dim_col_map[dim_key]
        roles_d = plan.td_roles[dim_key]
        out_rows: list[dict[str, Any]] = []
        for (county, cohort, dim_val, trans), exact_cnt in sorted(counts_d.items()):
            if cohort == "t0_panel" and county in plan.blackout_t0_counties:
                continue
            role = roles_d.get((county, cohort, dim_val, trans), "none")
            is_supp = role != "none"
            pub_cnt = None if is_supp else exact_cnt
            pub_tot = _safe_total(county)
            out_rows.append(
                {
                    "county_fips_2022": county,
                    "cohort_group": cohort,
                    dim_col: dim_val,
                    "status_transition": trans,
                    "voter_count": pub_cnt,
                    "is_suppressed": is_supp,
                    "suppression_role": "suppressed" if is_supp else "none",
                    "county_t0_total": pub_tot,
                    "voter_churn_rate": _safe_rate(cohort, pub_cnt, pub_tot),
                }
            )
        td_rows[dim_key] = out_rows
    return t1_rows, td_rows


def load_emitted_rows(
    out_dir: Path,
) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """Read ONLY emitted Parquet files from disk (zero access to raw inputs or plan)."""
    t1_rows = pq.read_table(out_dir / "county_status_transitions.parquet").to_pylist()
    td_rows: dict[str, list[dict[str, Any]]] = {}
    for dim_key, fname in (
        ("age", "county_age_transitions.parquet"),
        ("party", "county_party_transitions.parquet"),
        ("race", "county_race_transitions.parquet"),
    ):
        fpath = out_dir / fname
        if fpath.is_file():
            td_rows[dim_key] = pq.read_table(fpath).to_pylist()
    return t1_rows, td_rows


def solve_adversary_bounds(
    t1_rows: Sequence[Mapping[str, Any]],
    td_rows_by_dim: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    min_k: int = kit.DEFAULT_MIN_CELL_K,
    external_public_totals: Mapping[str, int] | None = None,
    external_registered_totals: Mapping[str, int] | None = None,
    protected_counties: Mapping[str, int] | None = None,
) -> AdversaryReport:
    """Blind algebraic LP/bound adversary inspecting ONLY emitted Parquet rows.

    Attempts to crack suppressed cells and protected-voter counts using:
    1. Role-oracle check (suppression_role strictly in {"none", "suppressed"}).
    2. Direct small-cell & NULL-consistency checks.
    3. Rate-inversion check (voter_count / voter_churn_rate or rate * county_t0_total).
    4. Exact 2D-slice LP bounds against published Table 1 counts.
    5. Cross-2D lower-bound union + 1D marginal subtraction against published county_t0_total.
    6. Utah MN2 external-total differencing against BOTH full T_public AND EAVS A1a registered
       sub-cohort T_reg (active + inactive), with NO pub_sum > 0 bypass and full 2D UB checks.
    """
    violations: list[str] = []
    exact_recoveries: list[str] = []
    tight_upper_bounds: list[str] = []
    mn2_leaks: list[str] = []
    role_oracle_violations: list[str] = []

    def _check_common_row(table_label: str, row: Mapping[str, Any]) -> None:
        role = row.get("suppression_role")
        is_supp = bool(row.get("is_suppressed"))
        cnt = row.get("voter_count")
        tot = row.get("county_t0_total")
        rate = row.get("voter_churn_rate")
        cohort = row.get("cohort_group")

        if role not in {"none", "suppressed"}:
            role_oracle_violations.append(
                f"{table_label}: leaked granular suppression_role={role!r}"
            )
        if is_supp and role != "suppressed":
            role_oracle_violations.append(
                f"{table_label}: is_suppressed=True with suppression_role={role!r}"
            )
        if not is_supp and role != "none":
            role_oracle_violations.append(
                f"{table_label}: is_suppressed=False with suppression_role={role!r}"
            )

        if is_supp:
            if cnt is not None:
                violations.append(f"{table_label}: suppressed row leaked voter_count={cnt}")
            if rate is not None:
                violations.append(f"{table_label}: suppressed row leaked voter_churn_rate={rate}")
        else:
            if cnt is None:
                violations.append(f"{table_label}: unsuppressed row has NULL voter_count")
            elif 1 <= int(cnt) < min_k:
                violations.append(
                    f"{table_label}: unsuppressed small cell voter_count={cnt} < {min_k}"
                )

        if tot is not None and int(tot) < min_k:
            violations.append(f"{table_label}: published county_t0_total={tot} < {min_k}")

        # Rate-inversion check: rate must NEVER be published when total or count is NULL.
        if rate is not None:
            if tot is None or cnt is None or cohort != "t0_panel":
                violations.append(
                    f"{table_label}: rate-inversion leak (rate={rate}, tot={tot}, "
                    f"cnt={cnt}, cohort={cohort})"
                )
        if tot is None and rate is not None:
            violations.append(f"{table_label}: rate published despite NULL county_t0_total")

    # Index Table 1 rows.
    t1_by_key: dict[tuple[str, str, str], Mapping[str, Any]] = {}
    t1_by_county_t0: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    pub_total_by_county: dict[str, int | None] = {}

    for row in t1_rows:
        _check_common_row("county_status_transitions", row)
        county = str(row["county_fips_2022"])
        cohort = str(row["cohort_group"])
        trans = str(row["status_transition"])
        t1_by_key[(county, cohort, trans)] = row
        if cohort == "t0_panel":
            t1_by_county_t0[county].append(row)
        prev_tot = pub_total_by_county.get(county, "UNSET")
        if prev_tot == "UNSET":
            pub_total_by_county[county] = row["county_t0_total"]
        elif prev_tot != row["county_t0_total"]:
            violations.append(f"Table 1 non-uniform county_t0_total in county {county}")

    # Index 2D tables and compute per-dimension suppressed counts and slice LP bounds.
    dim_slice_supp_counts: dict[str, dict[tuple[str, str, str], int]] = {}
    lb_obs_by_t1_key: dict[tuple[str, str, str], int] = defaultdict(lambda: 1)
    emitted_2d_t0_by_county: dict[str, int] = defaultdict(int)
    emitted_2d_t0_reg_by_county: dict[str, int] = defaultdict(int)

    for dim_key, rows in td_rows_by_dim.items():
        by_slice: dict[tuple[str, str, str], list[Mapping[str, Any]]] = defaultdict(list)
        dim_slice_supp_counts[dim_key] = {}
        for row in rows:
            _check_common_row(f"county_{dim_key}_transitions", row)
            county = str(row["county_fips_2022"])
            cohort = str(row["cohort_group"])
            trans = str(row["status_transition"])
            if cohort == "t0_panel":
                emitted_2d_t0_by_county[county] += 1
                if trans.startswith(("active_to_", "inactive_to_")):
                    emitted_2d_t0_reg_by_county[county] += 1
            if row["county_t0_total"] != pub_total_by_county.get(county):
                violations.append(
                    f"county_{dim_key}_transitions: county_t0_total mismatch vs Table 1 in {county}"
                )
            tk = (county, cohort, trans)
            by_slice[tk].append(row)

        for tk, srows in by_slice.items():
            t1_row = t1_by_key.get(tk)
            if t1_row is None:
                violations.append(f"county_{dim_key}_transitions: orphan slice {tk}")
                continue
            supp_rows = [r for r in srows if r["is_suppressed"]]
            unsupp_rows = [r for r in srows if not r["is_suppressed"]]
            if t1_row["is_suppressed"]:
                # Every non-zero 2D row under a hidden Table 1 transition MUST be suppressed.
                unsupp_nonzero = [r for r in unsupp_rows if int(r["voter_count"] or 0) > 0]
                if unsupp_nonzero:
                    violations.append(
                        f"Cross-table leak in {dim_key} under hidden Table 1 cell {tk}: "
                        f"{len(unsupp_nonzero)} unsuppressed row(s)"
                    )
                n_emitted = len(supp_rows)
                dim_slice_supp_counts[dim_key][tk] = n_emitted
                if n_emitted > lb_obs_by_t1_key[tk]:
                    lb_obs_by_t1_key[tk] = n_emitted
            else:
                # Published Table 1 cell M_k: check exact LP bounds on every suppressed 2D cell.
                if supp_rows:
                    m_k = int(t1_row["voter_count"])
                    pub_2d_sum = sum(int(r["voter_count"]) for r in unsupp_rows)
                    r_slice = m_k - pub_2d_sum
                    n_s = len(supp_rows)
                    lb_cell = 1
                    ub_cell = r_slice - (n_s - 1)
                    if n_s < 2 or lb_cell == ub_cell:
                        exact_recoveries.append(
                            f"2D slice {dim_key} {tk}: exact recovery R={r_slice}, |S|={n_s}"
                        )
                    if ub_cell < min_k:
                        tight_upper_bounds.append(
                            f"2D slice {dim_key} {tk}: UB={ub_cell} < {min_k} "
                            f"(R={r_slice}, |S|={n_s})"
                        )

    def _audit_mn2_external_total(
        *,
        label: str,
        county: str,
        t_ext: int,
        n_prot: int,
        sub_rows: Sequence[Mapping[str, Any]],
        emitted_2d_count: int,
        pub_tot: int | None,
    ) -> None:
        if pub_tot is not None:
            mn2_leaks.append(
                f"{label} county {county} (n_prot={n_prot}): county_t0_total was NOT NULL!"
            )
        sub_hidden = [
            (county, "t0_panel", str(r["status_transition"]))
            for r in sub_rows
            if r["is_suppressed"]
        ]
        sub_pub_sum = sum(int(r["voter_count"]) for r in sub_rows if not r["is_suppressed"])
        sum_lb_ext = sum(max(1, lb_obs_by_t1_key.get(tk, 1)) for tk in sub_hidden)

        if not sub_rows:
            # True blackout county: ZERO 1D or 2D rows emitted so sum_lb == 0!
            if emitted_2d_count > 0:
                mn2_leaks.append(
                    f"{label} county {county}: blackout omitted Table 1 but leaked "
                    f"{emitted_2d_count} 2D row(s)"
                )
            if t_ext >= min_k and (t_ext - sum_lb_ext) < min_k:
                mn2_leaks.append(
                    f"{label} county {county}: blackout UB(n_prot)={t_ext - sum_lb_ext} < {min_k}"
                )
            return

        # Non-blackout county: NO pub_sum > 0 escape hatch! Even when pub_sum == 0,
        # emitted suppressed rows reveal sum_lb_ext >= 1 and cap n_prot <= T_ext - sum_lb_ext.
        r_ext = t_ext - sub_pub_sum
        ub_n_prot = r_ext - sum_lb_ext
        if not sub_hidden:
            mn2_leaks.append(
                f"{label} county {county}: 0 hidden transitions -> exact leak "
                f"T_ext({t_ext}) - pub_sum({sub_pub_sum}) = {r_ext}"
            )
            return
        if t_ext < min_k:
            mn2_leaks.append(
                f"{label} county {county}: emitted {len(sub_rows)} t0_panel row(s) with "
                f"sum_LB={sum_lb_ext} despite T_ext={t_ext} < {min_k}"
            )
            return
        if ub_n_prot < min_k or (r_ext - sum_lb_ext - n_prot) < min_k:
            mn2_leaks.append(
                f"{label} county {county}: tight external-total leak UB(n_prot)={ub_n_prot} "
                f"(R_ext={r_ext}, sum_LB={sum_lb_ext}, n_prot={n_prot})"
            )
        for tk in sub_hidden:
            lb_tk = max(1, lb_obs_by_t1_key.get(tk, 1))
            ub_tk_ext = r_ext - (sum_lb_ext - lb_tk)
            if ub_tk_ext < min_k or lb_tk == ub_tk_ext:
                mn2_leaks.append(f"{label} county {county} {tk}: UB_ext={ub_tk_ext} < {min_k}")
            for dim_key, slice_counts in dim_slice_supp_counts.items():
                m_d = slice_counts.get(tk, 0)
                if m_d > 0:
                    ub_2d_cell_ext = ub_tk_ext - (m_d - 1)
                    if ub_2d_cell_ext < min_k or ub_2d_cell_ext == 1:
                        mn2_leaks.append(
                            f"{label} county {county} 2D {dim_key} {tk}: "
                            f"UB_2d_ext={ub_2d_cell_ext} < {min_k} (UB_tk={ub_tk_ext}, m_d={m_d})"
                        )

    # Cross-2D lower-bound union + 1D marginal subtraction + MN2 total & EAVS A1a checks.
    all_counties = sorted(
        set(t1_by_county_t0.keys())
        | set((external_public_totals or {}).keys())
        | set((external_registered_totals or {}).keys())
    )
    for county in all_counties:
        grp_rows = t1_by_county_t0.get(county, [])
        pub_tot = pub_total_by_county.get(county)
        hidden_keys = [
            (county, "t0_panel", str(r["status_transition"]))
            for r in grp_rows
            if r["is_suppressed"]
        ]
        pub_sum = sum(int(r["voter_count"]) for r in grp_rows if not r["is_suppressed"])

        if pub_tot is not None and hidden_keys:
            r_1d = int(pub_tot) - pub_sum
            lbs = {tk: max(1, lb_obs_by_t1_key.get(tk, 1)) for tk in hidden_keys}
            sum_lb = sum(lbs.values())
            if len(hidden_keys) < 2:
                exact_recoveries.append(
                    f"1D county {county}: single hidden transition {hidden_keys[0]} R={r_1d}"
                )
            for tk in hidden_keys:
                lb_tk = lbs[tk]
                ub_tk = r_1d - (sum_lb - lb_tk)
                if lb_tk == ub_tk:
                    exact_recoveries.append(
                        f"Cross-2D union county {county} {tk}: exact recovery LB==UB=={lb_tk}"
                    )
                if ub_tk < min_k:
                    tight_upper_bounds.append(
                        f"Cross-2D union county {county} {tk}: UB={ub_tk} < {min_k} "
                        f"(R_1d={r_1d}, sum_LB={sum_lb})"
                    )
                # Also propagate UB(tk) down to individual 2D cells inside hidden tk.
                for dim_key, slice_counts in dim_slice_supp_counts.items():
                    m_d = slice_counts.get(tk, 0)
                    if m_d > 0:
                        ub_2d_cell = ub_tk - (m_d - 1)
                        if ub_2d_cell == 1:
                            exact_recoveries.append(
                                f"Hidden 2D cell {dim_key} {tk}: exact recovery UB=1"
                            )
                        if ub_2d_cell < min_k:
                            tight_upper_bounds.append(
                                f"Hidden 2D cell {dim_key} {tk}: UB={ub_2d_cell} < {min_k} "
                                f"(UB_tk={ub_tk}, m_d={m_d})"
                            )

        n_prot = int((protected_counties or {}).get(county, 0))
        if 1 <= n_prot < min_k:
            if external_public_totals and county in external_public_totals:
                _audit_mn2_external_total(
                    label="MN2_total",
                    county=county,
                    t_ext=int(external_public_totals[county]),
                    n_prot=n_prot,
                    sub_rows=grp_rows,
                    emitted_2d_count=emitted_2d_t0_by_county.get(county, 0),
                    pub_tot=pub_tot,
                )
            if external_registered_totals and county in external_registered_totals:
                reg_rows = [
                    r
                    for r in grp_rows
                    if str(r["status_transition"]).startswith(("active_to_", "inactive_to_"))
                ]
                _audit_mn2_external_total(
                    label="MN2_eavs_a1a_reg",
                    county=county,
                    t_ext=int(external_registered_totals[county]),
                    n_prot=n_prot,
                    sub_rows=reg_rows,
                    emitted_2d_count=emitted_2d_t0_reg_by_county.get(county, 0),
                    pub_tot=pub_tot,
                )

    return AdversaryReport(
        violations=tuple(violations),
        exact_recoveries=tuple(exact_recoveries),
        tight_upper_bounds=tuple(tight_upper_bounds),
        mn2_leaks=tuple(mn2_leaks),
        role_oracle_violations=tuple(role_oracle_violations),
    )


def _export_synthetic_nc_panel(
    tmp_path: Path,
    name: str,
    voters: Sequence[dict[str, Any]],
    *,
    allow_race: bool = True,
) -> tuple[Path, kit.PartnerExportResult]:
    """Write t0/t1 Parquet snapshots from voter specs and run DuckDB export_partner_churn."""
    t0_rows: list[dict[str, Any]] = []
    t1_rows: list[dict[str, Any]] = []
    for idx, spec in enumerate(voters, start=1):
        vid = spec.get("ncid", f"V{idx:07d}")
        race_norm = spec.get("race", "WHITE")
        rc, eth = RACE_TO_NC_CODES[race_norm]
        age_v = AGE_BAND_TO_SAMPLE_AGE[spec.get("age_band", "30-34")]
        party = spec.get("party", "DEM")
        county = spec["county"]
        base = {
            "ncid": vid,
            "county_fips_2022": county,
            "age_at_year_end": age_v,
            "party_cd": party,
            "race_code": rc,
            "ethnic_code": eth,
            "voter_status_reason_desc": "",
            "confidential_ind": "N",
        }
        if spec.get("st0") is not None:
            t0_rows.append(
                {
                    **base,
                    "status_cd": spec["st0"],
                    "confidential_ind": spec.get("conf0", "N"),
                    "voter_status_reason_desc": spec.get("reason0", ""),
                }
            )
            for extra in spec.get("extra_t0", ()):
                t0_rows.append({**base, **extra})
        if spec.get("st1") is not None:
            t1_rows.append(
                {
                    **base,
                    "status_cd": spec["st1"],
                    "confidential_ind": spec.get("conf1", "N"),
                    "voter_status_reason_desc": spec.get("reason1", ""),
                }
            )
            for extra in spec.get("extra_t1", ()):
                t1_rows.append({**base, **extra})

    p0 = tmp_path / f"{name}_t0.parquet"
    p1 = tmp_path / f"{name}_t1.parquet"
    pq.write_table(pa.Table.from_pylist(t0_rows), p0)
    pq.write_table(pa.Table.from_pylist(t1_rows), p1)
    out_dir = tmp_path / f"{name}_out"
    res = kit.export_partner_churn(
        p0,
        p1,
        out_dir,
        state_abbr="NC",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="nc_sbe",
        data_license="CC0-1.0",
        allow_self_reported_race=allow_race,
    )
    return out_dir, res


# ---------------------------------------------------------------------------
# Suite F1: Attack A Slack Stealing (5 Variants: A1-A5)
# ---------------------------------------------------------------------------


def test_f1_attack_a_slack_stealing_5_variants(tmp_path: Path) -> None:
    """F1: Defeat all 5 Attack A slack-stealing variants including P0-A role-oracle regression."""
    # Variant A1: slack == 0 (t0_panel=[100, 11, 1], where 11 spans 11 distinct age bands -> LB=11).
    t1_a1 = {
        ("37001", "t0_panel", "active_to_active"): 100,
        ("37001", "t0_panel", "active_to_inactive"): 11,
        ("37001", "t0_panel", "active_to_removed"): 1,
    }
    td_a1 = {
        "age": {
            ("37001", "t0_panel", "30-34", "active_to_active"): 100,
            **{
                ("37001", "t0_panel", band, "active_to_inactive"): 1
                for band in ALL_15_AGE_BANDS[:11]
            },
            ("37001", "t0_panel", "30-34", "active_to_removed"): 1,
        },
        "party": {
            ("37001", "t0_panel", "DEM", "active_to_active"): 100,
            ("37001", "t0_panel", "DEM", "active_to_inactive"): 11,
            ("37001", "t0_panel", "DEM", "active_to_removed"): 1,
        },
    }
    plan_a1 = kit.compute_leak_proof_suppression(t1_a1, td_a1, {"37001": 112}, min_k=11)
    rows_t1, rows_td = _materialize_plan_rows(t1_a1, td_a1, {"37001": 112}, plan_a1)
    rep_a1 = solve_adversary_bounds(rows_t1, rows_td)
    assert rep_a1.is_clean, f"A1 failed: {rep_a1}"

    # Variant A2: slack in 1..9 ([100, 14, 3] with LB(14)=8, LB(3)=3 -> r_h - sum_lb = 6 < 10).
    t1_a2 = {
        ("37002", "t0_panel", "active_to_active"): 100,
        ("37002", "t0_panel", "active_to_inactive"): 14,
        ("37002", "t0_panel", "active_to_removed"): 3,
    }
    td_a2 = {
        "age": {
            ("37002", "t0_panel", "30-34", "active_to_active"): 100,
            **{
                ("37002", "t0_panel", band, "active_to_inactive"): (7 if idx == 0 else 1)
                for idx, band in enumerate(ALL_15_AGE_BANDS[:8])
            },
            **{
                ("37002", "t0_panel", band, "active_to_removed"): 1 for band in ALL_15_AGE_BANDS[:3]
            },
        },
        "party": {
            ("37002", "t0_panel", "DEM", "active_to_active"): 100,
            ("37002", "t0_panel", "DEM", "active_to_inactive"): 14,
            ("37002", "t0_panel", "DEM", "active_to_removed"): 3,
        },
    }
    plan_a2 = kit.compute_leak_proof_suppression(t1_a2, td_a2, {"37002": 117}, min_k=11)
    rows_t1, rows_td = _materialize_plan_rows(t1_a2, td_a2, {"37002": 117}, plan_a2)
    rep_a2 = solve_adversary_bounds(rows_t1, rows_td)
    assert rep_a2.is_clean, f"A2 failed: {rep_a2}"

    # Variant A3: zero-gain candidate skipping
    # ([100, 12, 15, 2], LB(12)=12 [skip], LB(15)=1 [pick]).
    t1_a3 = {
        ("37003", "t0_panel", "active_to_active"): 100,
        ("37003", "t0_panel", "active_to_inactive"): 12,
        ("37003", "t0_panel", "inactive_to_active"): 15,
        ("37003", "t0_panel", "active_to_removed"): 2,
    }
    td_a3 = {
        "age": {
            ("37003", "t0_panel", "30-34", "active_to_active"): 100,
            **{
                ("37003", "t0_panel", band, "active_to_inactive"): 1
                for band in ALL_15_AGE_BANDS[:12]
            },
            ("37003", "t0_panel", "30-34", "inactive_to_active"): 15,
            ("37003", "t0_panel", "30-34", "active_to_removed"): 2,
        },
        "party": {
            ("37003", "t0_panel", "DEM", "active_to_active"): 100,
            ("37003", "t0_panel", "DEM", "active_to_inactive"): 12,
            ("37003", "t0_panel", "DEM", "inactive_to_active"): 15,
            ("37003", "t0_panel", "DEM", "active_to_removed"): 2,
        },
    }
    plan_a3 = kit.compute_leak_proof_suppression(t1_a3, td_a3, {"37003": 129}, min_k=11)
    # Must pick inactive_to_active (15, LB=1 -> slack=14) so 100 stays published and slack >= 10.
    assert ("37003", "t0_panel", "inactive_to_active") in plan_a3.t1_roles
    assert ("37003", "t0_panel", "active_to_active") not in plan_a3.t1_roles
    rows_t1, rows_td = _materialize_plan_rows(t1_a3, td_a3, {"37003": 129}, plan_a3)
    rep_a3 = solve_adversary_bounds(rows_t1, rows_td)
    assert rep_a3.is_clean, f"A3 failed: {rep_a3}"

    # Variant A4: P0-A suppression_role lower-bound oracle regression ([88, 11, 1], total=100).
    # If on-disk suppression_role emitted "primary" vs "secondary_county", an adversary would know
    # x_sec >= 11 and x_pri >= 1 with x_pri + x_sec = 12, solving uniquely to x_pri=1, x_sec=11!
    voters_a4: list[dict[str, Any]] = []
    for _ in range(88):
        voters_a4.append({"county": "37004", "st0": "A", "st1": "A"})
    for _ in range(11):
        voters_a4.append({"county": "37004", "st0": "A", "st1": "I"})
    voters_a4.append({"county": "37004", "st0": "A", "st1": "R"})

    out_a4, _res_a4 = _export_synthetic_nc_panel(tmp_path, "f1_a4_role_oracle", voters_a4)
    disk_t1, disk_td = load_emitted_rows(out_a4)
    rep_a4 = solve_adversary_bounds(disk_t1, disk_td)
    assert rep_a4.is_clean, f"A4 role-oracle failed: {rep_a4}"

    # Verify in-memory SuppressionPlan STILL keeps granular roles for auditability, while disk
    # emits ONLY "none" / "suppressed" so both hidden cells are indistinguishable (LB=1, UB=11).
    t1_a4_mem = {
        ("37004", "t0_panel", "active_to_active"): 88,
        ("37004", "t0_panel", "active_to_inactive"): 11,
        ("37004", "t0_panel", "active_to_removed"): 1,
    }
    plan_a4 = kit.compute_leak_proof_suppression(t1_a4_mem, {}, {"37004": 100}, min_k=11)
    assert plan_a4.t1_roles[("37004", "t0_panel", "active_to_removed")] == "primary"
    assert plan_a4.t1_roles[("37004", "t0_panel", "active_to_inactive")] == "secondary_county"

    t1_a4_supp = [r for r in disk_t1 if r["is_suppressed"]]
    assert len(t1_a4_supp) == 2
    assert {r["suppression_role"] for r in t1_a4_supp} == {"suppressed"}
    for dim_name, drows in disk_td.items():
        assert {r["suppression_role"] for r in drows}.issubset({"none", "suppressed"}), dim_name

    # Negative control: prove blind adversary catches P0-A if granular roles were ever leaked.
    leaked_role_rows = [
        {**r, "suppression_role": "secondary_county"}
        if r["status_transition"] == "active_to_inactive"
        else dict(r)
        for r in disk_t1
    ]
    neg_a4 = solve_adversary_bounds(leaked_role_rows, disk_td)
    assert neg_a4.role_oracle_violations, "Adversary failed to detect P0-A granular role leak!"

    # Variant A5: 2D-slice back-suppression.
    # Part 1: Table 1 cell 15 split [12, 2, 1] -> suppressing 12 yields R=15, |S|=3, U=13 >= 11
    #         (Table 1 cell 15 can stay published!).
    # Part 2: Table 1 cell 15 split [1]*15 across 15 age bands -> R=15, |S|=15, U=1 < 11 ->
    #         MUST back-suppress Table 1 cell 15 itself and cascade cleanly!
    t1_a5 = {
        ("37005", "t0_panel", "active_to_active"): 100,
        ("37005", "t0_panel", "active_to_inactive"): 15,
        ("37005", "t0_panel", "inactive_to_active"): 15,
    }
    td_a5 = {
        "age": {
            ("37005", "t0_panel", "30-34", "active_to_active"): 100,
            ("37005", "t0_panel", "25-29", "active_to_inactive"): 12,
            ("37005", "t0_panel", "30-34", "active_to_inactive"): 2,
            ("37005", "t0_panel", "35-39", "active_to_inactive"): 1,
            **{("37005", "t0_panel", band, "inactive_to_active"): 1 for band in ALL_15_AGE_BANDS},
        },
        "party": {
            ("37005", "t0_panel", "DEM", "active_to_active"): 100,
            ("37005", "t0_panel", "DEM", "active_to_inactive"): 15,
            ("37005", "t0_panel", "DEM", "inactive_to_active"): 15,
        },
    }
    plan_a5 = kit.compute_leak_proof_suppression(t1_a5, td_a5, {"37005": 130}, min_k=11)
    assert ("37005", "t0_panel", "inactive_to_active") in plan_a5.t1_roles
    rows_t1, rows_td = _materialize_plan_rows(t1_a5, td_a5, {"37005": 130}, plan_a5)
    rep_a5 = solve_adversary_bounds(rows_t1, rows_td)
    assert rep_a5.is_clean, f"A5 failed: {rep_a5}"


# ---------------------------------------------------------------------------
# Suite F2: Attack B Cross-2D Lower-Bound Union + Rate Inversion
# ---------------------------------------------------------------------------


def test_f2_attack_b_cross_2d_lower_bound_union_and_rate_inversion(tmp_path: Path) -> None:
    """F2: Joint cross-table LB_union across age/party/race + zero rate-inversion leaks."""
    # tk_1 (active_to_inactive=11): 1 party (DEM), 2 races (WHITE/BLACK), 10 age bands -> LB=10.
    # tk_2 (active_to_removed=9): 1 age band, 5 parties (or 7 distinct races) -> LB=7.
    # Plus active_to_active=100 (total=120). Sum(LB_union) = 10 + 7 = 17 vs R_H = 20 -> slack = 3!
    voters: list[dict[str, Any]] = []
    for _ in range(100):
        voters.append(
            {
                "county": "37010",
                "st0": "A",
                "st1": "A",
                "age_band": "30-34",
                "party": "DEM",
                "race": "WHITE",
            }
        )
    # tk_1: 11 voters across 10 age bands (2 in first band, 1 in next 9), 1 party, 2 races.
    for idx, band in enumerate(ALL_15_AGE_BANDS[:10]):
        n_here = 2 if idx == 0 else 1
        for _ in range(n_here):
            voters.append(
                {
                    "county": "37010",
                    "st0": "A",
                    "st1": "I",
                    "age_band": band,
                    "party": "DEM",
                    "race": "WHITE" if idx < 5 else "BLACK",
                }
            )
    # tk_2: 9 voters across 1 age band, 5 parties, and all 7 races (LB_union = 7!).
    for idx, race in enumerate(ALL_7_RACES):
        n_here = 3 if idx == 0 else 1
        for _ in range(n_here):
            voters.append(
                {
                    "county": "37010",
                    "st0": "A",
                    "st1": "R",
                    "age_band": "30-34",
                    "party": ALL_5_PARTIES[idx % 5],
                    "race": race,
                }
            )

    out_dir, _res = _export_synthetic_nc_panel(tmp_path, "f2_attack_b", voters, allow_race=True)
    disk_t1, disk_td = load_emitted_rows(out_dir)
    rep = solve_adversary_bounds(disk_t1, disk_td)
    assert rep.is_clean, f"F2 Attack B failed: {rep}"

    # Verify rate-inversion defense: if county_t0_total was nulled, EVERY row in 37010 has
    # voter_churn_rate=None; otherwise active_to_active was suppressed or slack >= 10!
    c_t1 = [r for r in disk_t1 if r["county_fips_2022"] == "37010"]
    if c_t1[0]["county_t0_total"] is None:
        assert all(r["voter_churn_rate"] is None for r in c_t1)
        for dim_rows in disk_td.values():
            for r in dim_rows:
                if r["county_fips_2022"] == "37010":
                    assert r["county_t0_total"] is None
                    assert r["voter_churn_rate"] is None


# ---------------------------------------------------------------------------
# Suite F3: Attack C Utah MN2 Protected-Voter External-Total Differencing
# ---------------------------------------------------------------------------


def test_f3_utah_mn2_external_total_differencing_5_cases(tmp_path: Path) -> None:
    """F3: Close P0-B Utah MN2 external-total differencing across all 5 cases (C1-C5)."""
    # C1 (P0-B exact-leak case): T_public=100, n_prot=3, non-protected t0_panel=[60, 20, 17]
    # (all >= 11, zero primary suppressions!).
    voters_c1: list[dict[str, Any]] = []
    for _ in range(60):
        voters_c1.append({"county": "49035", "st0": "A", "st1": "A"})
    for _ in range(20):
        voters_c1.append({"county": "49035", "st0": "A", "st1": "I"})
    for _ in range(17):
        voters_c1.append({"county": "49035", "st0": "I", "st1": "A"})
    for idx in range(3):
        voters_c1.append(
            {
                "county": "49035",
                "st0": "A",
                "st1": "R",
                "reason1": "voters_removed_at_risk",
                "conf1": "Y" if idx == 0 else "N",
            }
        )

    out_c1, res_c1 = _export_synthetic_nc_panel(tmp_path, "f3_c1", voters_c1)
    disk_t1, disk_td = load_emitted_rows(out_c1)
    rep_c1 = solve_adversary_bounds(
        disk_t1,
        disk_td,
        external_public_totals={"49035": 100},
        protected_counties={"49035": 3},
    )
    assert rep_c1.is_clean, f"C1 P0-B leak failed: {rep_c1}"
    # Negative control: prove blind adversary catches unpatched P0-B ([60, 20, 17], 0 hidden).
    unpatched_c1_rows = [
        {
            "county_fips_2022": "49035",
            "cohort_group": "t0_panel",
            "status_transition": tr,
            "voter_count": cnt,
            "is_suppressed": False,
            "suppression_role": "none",
            "county_t0_total": None,
            "voter_churn_rate": None,
        }
        for tr, cnt in (
            ("active_to_active", 60),
            ("active_to_inactive", 20),
            ("inactive_to_active", 17),
        )
    ]
    neg_c1 = solve_adversary_bounds(
        unpatched_c1_rows,
        {},
        external_public_totals={"49035": 100},
        protected_counties={"49035": 3},
    )
    assert neg_c1.mn2_leaks, "Adversary failed to detect unpatched P0-B exact MN2 leak!"
    # Confirm county_t0_total is NULL, >=1 t0_panel cell suppressed, role never leaks "protected".
    c1_t0 = [r for r in disk_t1 if r["cohort_group"] == "t0_panel"]
    assert all(r["county_t0_total"] is None for r in c1_t0)
    assert any(r["is_suppressed"] for r in c1_t0)
    assert {r["suppression_role"] for r in disk_t1}.issubset({"none", "suppressed"})
    # Confirm zero mention of protected counts or "protected_margin" in Parquet, receipts, or ODCS.
    for tbl_name, pq_path in res_c1.parquets.items():
        rec_text = res_c1.receipts[tbl_name].read_text(encoding="utf-8")
        odcs_text = res_c1.odcs_contracts[tbl_name].read_text(encoding="utf-8")
        assert "secondary_protected_margin" not in rec_text
        assert "secondary_protected_margin" not in odcs_text
        assert "excluded_protected" not in rec_text
        assert "n_prot" not in rec_text
        assert "voters_removed_at_risk" not in json.dumps(pq.read_table(pq_path).to_pylist())

    # C2: T_public=100, n_prot=1, non-protected=[60, 20, 15, 4] with dense 2D slices
    # (LB(15)=12, LB(4)=4).
    t1_c2 = {
        ("49011", "t0_panel", "active_to_active"): 60,
        ("49011", "t0_panel", "active_to_inactive"): 20,
        ("49011", "t0_panel", "inactive_to_active"): 15,
        ("49011", "t0_panel", "active_to_removed"): 4,
    }
    td_c2 = {
        "age": {
            ("49011", "t0_panel", "30-34", "active_to_active"): 60,
            ("49011", "t0_panel", "30-34", "active_to_inactive"): 20,
            **{
                ("49011", "t0_panel", band, "inactive_to_active"): (4 if idx == 0 else 1)
                for idx, band in enumerate(ALL_15_AGE_BANDS[:12])
            },
            **{
                ("49011", "t0_panel", band, "active_to_removed"): 1 for band in ALL_15_AGE_BANDS[:4]
            },
        },
        "party": {
            ("49011", "t0_panel", "DEM", "active_to_active"): 60,
            ("49011", "t0_panel", "DEM", "active_to_inactive"): 20,
            ("49011", "t0_panel", "DEM", "inactive_to_active"): 15,
            ("49011", "t0_panel", "DEM", "active_to_removed"): 4,
        },
    }
    plan_c2 = kit.compute_leak_proof_suppression(
        t1_c2, td_c2, {"49011": 99}, min_k=11, protected_t0_counts={"49011": 1}
    )
    rows_t1, rows_td = _materialize_plan_rows(t1_c2, td_c2, {"49011": 99}, plan_c2)
    rep_c2 = solve_adversary_bounds(
        rows_t1,
        rows_td,
        external_public_totals={"49011": 100},
        protected_counties={"49011": 1},
    )
    assert rep_c2.is_clean, f"C2 failed: {rep_c2}"

    # C3: tiny county T_public=15, n_prot=2, non-protected=[13] spread across 13 distinct age
    # bands -> full blackout omits ALL t0_panel rows (1D + 2D + zeros) so sum_LB == 0!
    voters_c3: list[dict[str, Any]] = [
        {"county": "49009", "st0": "A", "st1": "A", "age_band": band}
        for band in ALL_15_AGE_BANDS[:13]
    ] + [{"county": "49009", "st0": "A", "st1": "R", "reason1": "safe_at_home"} for _ in range(2)]
    out_c3, _res_c3 = _export_synthetic_nc_panel(tmp_path, "f3_c3", voters_c3)
    c3_t1, c3_td = load_emitted_rows(out_c3)
    assert [r for r in c3_t1 if r["cohort_group"] == "t0_panel"] == []
    for dim_name, drows in c3_td.items():
        assert [r for r in drows if r["cohort_group"] == "t0_panel"] == [], dim_name
    rep_c3 = solve_adversary_bounds(
        c3_t1,
        c3_td,
        external_public_totals={"49009": 15},
        external_registered_totals={"49009": 15},
        protected_counties={"49009": 2},
    )
    assert rep_c3.is_clean, f"C3 blackout existence-oracle failed: {rep_c3}"

    # Negative control for C3: prove blind adversary catches row-existence leak if suppressed 2D
    # rows (13 age bands) had been emitted alongside pub_sum=0 -> UB(n_prot)=15-13=2 < 11!
    leaked_c3_t1 = [
        {
            "county_fips_2022": "49009",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "voter_count": None,
            "is_suppressed": True,
            "suppression_role": "suppressed",
            "county_t0_total": None,
            "voter_churn_rate": None,
        }
    ]
    leaked_c3_age = [
        {
            "county_fips_2022": "49009",
            "cohort_group": "t0_panel",
            "age_band_5yr": band,
            "status_transition": "active_to_active",
            "voter_count": None,
            "is_suppressed": True,
            "suppression_role": "suppressed",
            "county_t0_total": None,
            "voter_churn_rate": None,
        }
        for band in ALL_15_AGE_BANDS[:13]
    ]
    neg_c3 = solve_adversary_bounds(
        leaked_c3_t1,
        {"age": leaked_c3_age},
        external_public_totals={"49009": 15},
        protected_counties={"49009": 2},
    )
    assert neg_c3.mn2_leaks, "Adversary failed to catch blackout 2D existence-oracle leak!"

    # C3b: Zero non-protected t0 voters + n_prot=3 + 15 t1_entrants (exact-recovery repro).
    # Must omit all t0_panel rows (including pre-seeded zeros!) while keeping t1_entrants intact!
    voters_c3b: list[dict[str, Any]] = [
        {"county": "49017", "st0": "A", "st1": "R", "reason1": "voters_removed_at_risk"}
        for _ in range(3)
    ] + [{"county": "49017", "st0": None, "st1": "A", "age_band": "25-29"} for _ in range(15)]
    out_c3b, _res_c3b = _export_synthetic_nc_panel(tmp_path, "f3_c3b_zero_t0", voters_c3b)
    c3b_t1, c3b_td = load_emitted_rows(out_c3b)
    assert [r for r in c3b_t1 if r["cohort_group"] == "t0_panel"] == []
    c3b_entrants = [r for r in c3b_t1 if r["cohort_group"] == "t1_entrants"]
    assert any(
        r["status_transition"] == "new_active" and r["voter_count"] == 15 for r in c3b_entrants
    )
    for dim_name, drows in c3b_td.items():
        assert [r for r in drows if r["cohort_group"] == "t0_panel"] == [], dim_name
    rep_c3b = solve_adversary_bounds(
        c3b_t1,
        c3b_td,
        external_public_totals={"49017": 3},
        external_registered_totals={"49017": 3},
        protected_counties={"49017": 3},
    )
    assert rep_c3b.is_clean, f"C3b zero-nonprotected-t0 failed: {rep_c3b}"

    # C3c (MAJOR-1 repro): EAVS A1a registered sub-cohort differencing with removed_to_* decoys!
    # 49035: active_to_active=60, active_to_inactive=20, inactive_to_active=17 (T_reg=100),
    # removed_to_removed=12, removed_to_dropped_from_file=13 (T_public=125), n_prot=3.
    # Step 4b MUST suppress inside active_to_*/inactive_to_*, NEVER solely removed_to_* decoys!
    voters_c3c: list[dict[str, Any]] = (
        [{"county": "49035", "st0": "A", "st1": "A"} for _ in range(60)]
        + [{"county": "49035", "st0": "A", "st1": "I"} for _ in range(20)]
        + [{"county": "49035", "st0": "I", "st1": "A"} for _ in range(17)]
        + [{"county": "49035", "st0": "R", "st1": "R"} for _ in range(12)]
        + [{"county": "49035", "st0": "R", "st1": None} for _ in range(13)]
        + [
            {"county": "49035", "st0": "A", "st1": "R", "reason1": "voters_removed_at_risk"}
            for _ in range(3)
        ]
    )
    out_c3c, _res_c3c = _export_synthetic_nc_panel(tmp_path, "f3_c3c_eavs_a1a", voters_c3c)
    c3c_t1, c3c_td = load_emitted_rows(out_c3c)
    c3c_reg_supp = [
        r
        for r in c3c_t1
        if r["cohort_group"] == "t0_panel"
        and r["status_transition"].startswith(("active_to_", "inactive_to_"))
        and r["is_suppressed"]
    ]
    assert len(c3c_reg_supp) >= 1, "MAJOR-1 regression: Step 4b failed to suppress registered row!"
    rep_c3c = solve_adversary_bounds(
        c3c_t1,
        c3c_td,
        external_public_totals={"49035": 125},
        external_registered_totals={"49035": 100},
        protected_counties={"49035": 3},
    )
    assert rep_c3c.is_clean, f"C3c EAVS A1a decoy failed: {rep_c3c}"

    # Negative control for C3c: prove adversary catches suppressing ONLY removed_to_* decoys.
    decoy_only_rows = [
        {
            "county_fips_2022": "49035",
            "cohort_group": "t0_panel",
            "status_transition": tr,
            "voter_count": cnt,
            "is_suppressed": cnt is None,
            "suppression_role": "suppressed" if cnt is None else "none",
            "county_t0_total": None,
            "voter_churn_rate": None,
        }
        for tr, cnt in (
            ("active_to_active", 60),
            ("active_to_inactive", 20),
            ("inactive_to_active", 17),
            ("removed_to_removed", None),
            ("removed_to_dropped_from_file", None),
        )
    ]
    neg_c3c = solve_adversary_bounds(
        decoy_only_rows,
        {},
        external_public_totals={"49035": 125},
        external_registered_totals={"49035": 100},
        protected_counties={"49035": 3},
    )
    assert neg_c3c.mn2_leaks, "Adversary failed to catch EAVS A1a removed_to_* decoy leak!"

    # C4: BOOL_OR conflict where voter is flagged confidential at t0 only OR t1 only
    # (including duplicate voter_key row with unprotected twin).
    voters_c4: list[dict[str, Any]] = (
        [{"county": "49049", "st0": "A", "st1": "A"} for _ in range(50)]
        + [{"county": "49049", "st0": "A", "st1": "I"} for _ in range(25)]
        + [{"county": "49049", "st0": "I", "st1": "A"} for _ in range(20)]
        + [
            # Confidential at t0 ONLY, unprotected at t1.
            {"county": "49049", "st0": "A", "st1": "A", "conf0": "Y", "conf1": "N"},
            # Unprotected at t0, confidential at t1 ONLY with unprotected duplicate twin!
            {
                "county": "49049",
                "st0": "A",
                "st1": "A",
                "conf0": "N",
                "conf1": "Y",
                "extra_t1": [{"status_cd": "A", "confidential_ind": "N"}],
            },
        ]
    )
    out_c4, _res_c4 = _export_synthetic_nc_panel(tmp_path, "f3_c4", voters_c4)
    c4_t1, c4_td = load_emitted_rows(out_c4)
    rep_c4 = solve_adversary_bounds(
        c4_t1,
        c4_td,
        external_public_totals={"49049": 97},
        protected_counties={"49049": 2},
    )
    assert rep_c4.is_clean, f"C4 BOOL_OR failed: {rep_c4}"
    c4_t0 = [r for r in c4_t1 if r["cohort_group"] == "t0_panel"]
    assert all(r["county_t0_total"] is None for r in c4_t0)
    # Neither protected voter can appear in active_to_active (50, NOT 51 or 52!).
    c4_aa = next(r for r in c4_t0 if r["status_transition"] == "active_to_active")
    assert c4_aa["voter_count"] in {None, 50}

    # C5: Boundary n_prot=10 (protected: county_t0_total=None, Step 4b active)
    # vs n_prot=11 (>= min_k: county_t0_total published, zero unnecessary blackout).
    t1_c5 = {
        ("49051", "t0_panel", "active_to_active"): 60,
        ("49051", "t0_panel", "active_to_inactive"): 20,
        ("49051", "t0_panel", "inactive_to_active"): 17,
        ("49053", "t0_panel", "active_to_active"): 60,
        ("49053", "t0_panel", "active_to_inactive"): 20,
        ("49053", "t0_panel", "inactive_to_active"): 17,
    }
    td_c5 = {"age": {(c, coh, "30-34", tr): cnt for (c, coh, tr), cnt in t1_c5.items()}}
    plan_c5 = kit.compute_leak_proof_suppression(
        t1_c5,
        td_c5,
        {"49051": 97, "49053": 97},
        min_k=11,
        protected_t0_counts={"49051": 10, "49053": 11},
    )
    assert "49051" in plan_c5.suppressed_county_t0_totals
    assert any(k[0] == "49051" for k in plan_c5.t1_roles)
    assert "49053" not in plan_c5.suppressed_county_t0_totals
    assert not any(k[0] == "49053" for k in plan_c5.t1_roles)
    rows_t1, rows_td = _materialize_plan_rows(t1_c5, td_c5, {"49051": 97, "49053": 97}, plan_c5)
    rep_c5 = solve_adversary_bounds(
        rows_t1,
        rows_td,
        external_public_totals={"49051": 107, "49053": 108},
        protected_counties={"49051": 10, "49053": 11},
    )
    assert rep_c5.is_clean, f"C5 boundary failed: {rep_c5}"


# ---------------------------------------------------------------------------
# Suite F4: 100-Trial Deterministic Randomized Sparse-County Fuzzing
# ---------------------------------------------------------------------------


def _draw_zipf_sparse_count(rng: random.Random) -> int:
    """Heavy mass on sparse 0..15 counts plus occasional medium/large cells."""
    roll = rng.random()
    if roll < 0.25:
        return 0
    if roll < 0.55:
        return rng.randint(1, 5)
    if roll < 0.80:
        return rng.randint(6, 15)
    if roll < 0.93:
        return rng.randint(16, 35)
    return rng.randint(36, 95)


def test_f4_100_trial_randomized_sparse_county_fuzz(tmp_path: Path) -> None:
    """F4: 100 deterministic sparse-county trials + 10 full DuckDB exports, 0 leaks allowed."""
    rng = random.Random(20261219)
    n_prot_choices = (0, 1, 2, 5, 10, 11, 15)
    transition_specs = (
        ("t0_panel", "active_to_active", "A", "A"),
        ("t0_panel", "active_to_inactive", "A", "I"),
        ("t0_panel", "active_to_removed", "A", "R"),
        ("t0_panel", "active_to_dropped_from_file", "A", None),
        ("t0_panel", "inactive_to_active", "I", "A"),
        ("t0_panel", "inactive_to_removed", "I", "R"),
        ("t0_panel", "removed_to_active", "R", "A"),
        ("t0_panel", "removed_to_removed", "R", "R"),
        ("t1_entrants", "new_active", None, "A"),
        ("t1_entrants", "new_inactive", None, "I"),
    )

    duckdb_trials_run = 0
    for trial in range(100):
        t1_counts: dict[tuple[str, str, str], int] = {}
        td_counts: dict[str, dict[tuple[str, str, str, str], int]] = {
            "age": {},
            "party": {},
            "race": {},
        }
        county_t0_totals: dict[str, int] = {}
        protected_t0_counts: dict[str, int] = {}
        external_public_totals: dict[str, int] = {}
        external_registered_totals: dict[str, int] = {}
        run_duckdb = trial < 10
        voters_for_duckdb: list[dict[str, Any]] = []

        n_counties = 2 if run_duckdb else 3
        for c_idx in range(n_counties):
            county = f"37{(trial * 3 + c_idx) % 99 + 1:03d}"
            while county in county_t0_totals:
                county = f"37{(int(county[2:]) + 1) % 99 + 1:03d}"
            for coh, tr in kit.CANONICAL_CORE_TRANSITIONS:
                t1_counts[(county, coh, tr)] = 0

            # Guarantee non-empty county with heavy sparse mass across all 15/5/7 buckets.
            t0_sum = 0
            t0_reg_sum = 0
            for coh, tr, st0, st1 in transition_specs:
                cnt = _draw_zipf_sparse_count(rng)
                if cnt == 0:
                    continue
                t1_counts[(county, coh, tr)] = cnt
                if coh == "t0_panel":
                    t0_sum += cnt
                    if tr.startswith(("active_to_", "inactive_to_")):
                        t0_reg_sum += cnt
                # Randomly choose concentrated vs maximally spread dimension assignment
                # to stress both single-cell and slack-stealing regimes!
                spread_mode = rng.choice(("spread_age", "spread_all", "concentrated"))
                age_pool = (
                    ALL_15_AGE_BANDS
                    if spread_mode in {"spread_age", "spread_all"}
                    else rng.sample(ALL_15_AGE_BANDS, k=rng.randint(1, 3))
                )
                party_pool = (
                    ALL_5_PARTIES
                    if spread_mode == "spread_all"
                    else rng.sample(ALL_5_PARTIES, k=rng.randint(1, 2))
                )
                race_pool = (
                    ALL_7_RACES
                    if spread_mode == "spread_all"
                    else rng.sample(ALL_7_RACES, k=rng.randint(1, 2))
                )
                for _ in range(cnt):
                    band = rng.choice(age_pool)
                    pty = rng.choice(party_pool)
                    rc = rng.choice(race_pool)
                    td_counts["age"][(county, coh, band, tr)] = (
                        td_counts["age"].get((county, coh, band, tr), 0) + 1
                    )
                    td_counts["party"][(county, coh, pty, tr)] = (
                        td_counts["party"].get((county, coh, pty, tr), 0) + 1
                    )
                    td_counts["race"][(county, coh, rc, tr)] = (
                        td_counts["race"].get((county, coh, rc, tr), 0) + 1
                    )
                    if run_duckdb:
                        voters_for_duckdb.append(
                            {
                                "county": county,
                                "st0": st0,
                                "st1": st1,
                                "age_band": band,
                                "party": pty,
                                "race": rc,
                            }
                        )

            if t0_sum == 0:
                # Seed at least one small t0 cell so every county participates in t0_panel.
                cnt = rng.randint(1, 14)
                t1_counts[(county, "t0_panel", "active_to_active")] = cnt
                t0_sum = cnt
                t0_reg_sum = cnt
                for _ in range(cnt):
                    band = rng.choice(ALL_15_AGE_BANDS)
                    pty = rng.choice(ALL_5_PARTIES)
                    rc = rng.choice(ALL_7_RACES)
                    td_counts["age"][(county, "t0_panel", band, "active_to_active")] = (
                        td_counts["age"].get((county, "t0_panel", band, "active_to_active"), 0) + 1
                    )
                    td_counts["party"][(county, "t0_panel", pty, "active_to_active")] = (
                        td_counts["party"].get((county, "t0_panel", pty, "active_to_active"), 0) + 1
                    )
                    td_counts["race"][(county, "t0_panel", rc, "active_to_active")] = (
                        td_counts["race"].get((county, "t0_panel", rc, "active_to_active"), 0) + 1
                    )
                    if run_duckdb:
                        voters_for_duckdb.append(
                            {
                                "county": county,
                                "st0": "A",
                                "st1": "A",
                                "age_band": band,
                                "party": pty,
                                "race": rc,
                            }
                        )

            n_prot = rng.choice(n_prot_choices)
            county_t0_totals[county] = t0_sum
            if n_prot > 0:
                protected_t0_counts[county] = n_prot
            external_public_totals[county] = t0_sum + n_prot
            external_registered_totals[county] = t0_reg_sum + n_prot
            if run_duckdb:
                for p_i in range(n_prot):
                    voters_for_duckdb.append(
                        {
                            "county": county,
                            "st0": "A",
                            "st1": "R",
                            "age_band": "30-34",
                            "party": "DEM",
                            "race": "WHITE",
                            "conf0": "Y" if p_i % 2 == 0 else "N",
                            "reason1": "voters_removed_at_risk",
                        }
                    )

        # 1. Verify full algebraic adversary over compute_leak_proof_suppression on ALL 100 trials.
        plan = kit.compute_leak_proof_suppression(
            t1_counts,
            td_counts,
            county_t0_totals,
            min_k=11,
            protected_t0_counts=protected_t0_counts,
        )
        rows_t1, rows_td = _materialize_plan_rows(t1_counts, td_counts, county_t0_totals, plan)
        rep = solve_adversary_bounds(
            rows_t1,
            rows_td,
            min_k=11,
            external_public_totals=external_public_totals,
            external_registered_totals=external_registered_totals,
            protected_counties=protected_t0_counts,
        )
        assert rep.is_clean, f"Trial {trial} leaked: {rep}"

        # 2. Run full end-to-end DuckDB export_partner_churn on 10 representative trials.
        if (
            run_duckdb
            and any(v["st0"] is not None for v in voters_for_duckdb)
            and any(v["st1"] is not None for v in voters_for_duckdb)
        ):
            out_dir, _res = _export_synthetic_nc_panel(
                tmp_path,
                f"f4_duckdb_trial_{trial}",
                voters_for_duckdb,
                allow_race=True,
            )
            disk_t1, disk_td = load_emitted_rows(out_dir)
            disk_rep = solve_adversary_bounds(
                disk_t1,
                disk_td,
                min_k=11,
                external_public_totals=external_public_totals,
                external_registered_totals=external_registered_totals,
                protected_counties=protected_t0_counts,
            )
            assert disk_rep.is_clean, f"End-to-end DuckDB trial {trial} leaked: {disk_rep}"
            duckdb_trials_run += 1

    assert duckdb_trials_run == 10


# ---------------------------------------------------------------------------
# Suite F5: Cross-Repo Handshake with voter_panel_agg_ingest (6 Tamper Drills)
# ---------------------------------------------------------------------------


def _resign_receipt(pq_path: Path) -> None:
    """Update sibling .sha256.json receipt after intentional semantic tampering."""
    rec_path = pq_path.with_name(f"{pq_path.name}.sha256.json")
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    meta = pq.read_metadata(pq_path)
    rec["parquet_sha256"] = hashlib.sha256(pq_path.read_bytes()).hexdigest()
    rec["row_count"] = int(meta.num_rows)
    rec["col_count"] = int(meta.num_columns)
    rec["size_bytes"] = int(pq_path.stat().st_size)
    rec_path.write_text(json.dumps(rec, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _run_eavs_ingestor_probe(repo_root: Path, code: str) -> subprocess.CompletedProcess[str]:
    """Run a probe against companions.state_admin.voter_panel_agg_ingest in repo env."""
    clean_env = {
        k: v for k, v in os.environ.items() if k not in {"UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV"}
    }
    return subprocess.run(
        ["uv", "--directory", str(repo_root), "run", "--frozen", "python", "-c", code],
        capture_output=True,
        text=True,
        env=clean_env,
        check=False,
    )


def test_f5_cross_repo_handshake_and_6_tampered_fail_closed_drills(tmp_path: Path) -> None:
    """F5: Valid partner-kit output ingests cleanly; all 6 tampered inputs fail closed."""
    # Build clean partner-kit output with ODCS v3.2.0 dim_county_2022 contracts + receipts.
    voters: list[dict[str, Any]] = []
    for i in range(60):
        voters.append(
            {
                "county": "37051",
                "st0": "A",
                "st1": "A",
                "age_band": "25-29" if i < 30 else "50-54",
                "party": "DEM" if i < 35 else "REP",
                "race": "WHITE" if i < 32 else "BLACK",
            }
        )
    for i in range(20):
        voters.append(
            {
                "county": "37051",
                "st0": "A",
                "st1": "I",
                "age_band": "30-34",
                "party": "DEM",
                "race": "WHITE",
            }
        )
    for i in range(18):
        voters.append(
            {
                "county": "37051",
                "st0": "I",
                "st1": "A",
                "age_band": "40-44",
                "party": "UNA",
                "race": "BLACK",
            }
        )
    for i in range(3):
        voters.append(
            {
                "county": "37051",
                "st0": "A",
                "st1": "R",
                "age_band": "30-34",
                "party": "DEM",
                "race": "WHITE",
            }
        )
    for i in range(15):
        voters.append(
            {
                "county": "37051",
                "st0": None,
                "st1": "A",
                "age_band": "18-19",
                "party": "UNA",
                "race": "HISPANIC",
            }
        )
    # Include a blackout t0 county (37099: 0 non-protected t0, 3 protected t0, 15 t1_entrants)
    # to prove blackout_t0_counties + t1_entrants ingests cleanly into voter_panel_agg_ingest.
    for _ in range(3):
        voters.append(
            {
                "county": "37099",
                "st0": "A",
                "st1": "R",
                "reason1": "voters_removed_at_risk",
            }
        )
    for _ in range(15):
        voters.append(
            {
                "county": "37099",
                "st0": None,
                "st1": "A",
                "age_band": "25-29",
                "party": "DEM",
                "race": "WHITE",
            }
        )

    clean_dir, res = _export_synthetic_nc_panel(tmp_path, "f5_clean", voters, allow_race=True)
    assert res.race_table_emitted is True

    # Verify standalone ODCS v3.2.0 dim_county_2022 FK contract before handshake.
    for tbl_name, odcs_path in res.odcs_contracts.items():
        contract = json.loads(odcs_path.read_text(encoding="utf-8"))
        assert contract["apiVersion"] == "v3.2.0"
        rels = contract["schema"][0]["relationships"]
        assert len(rels) == 1
        assert rels[0]["type"] == "foreignKey"
        assert rels[0]["from"] == f"{tbl_name}.county_fips_2022"
        assert rels[0]["to"] == "dim_county_2022.county_fips_2022"
        assert "description" not in rels[0]
        cprops = {(cp["vendor"], cp["property"]): cp["value"] for cp in rels[0]["customProperties"]}
        assert cprops[("ddk", "match")] == "equal"
        assert cprops[("ddk", "cardinality")] == "many_to_one"

    # Also verify export_partner_churn itself rejects malformed 3-digit FIPS ("999").
    bad_fips_p0 = tmp_path / "bad_fips_t0.parquet"
    bad_fips_p1 = tmp_path / "bad_fips_t1.parquet"
    bad_rows = [
        {
            "ncid": "NC0001",
            "county_fips_2022": "999",
            "status_cd": "A",
            "age_at_year_end": 30,
            "party_cd": "DEM",
        }
    ]
    pq.write_table(pa.Table.from_pylist(bad_rows), bad_fips_p0)
    pq.write_table(pa.Table.from_pylist(bad_rows), bad_fips_p1)
    with pytest.raises(ValueError, match="malformed or missing 5-digit county_fips_2022"):
        kit.export_partner_churn(
            bad_fips_p0,
            bad_fips_p1,
            tmp_path / "bad_fips_out",
            state_abbr="NC",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            preset="nc_sbe",
        )

    # Locate monorepo root for live companions.state_admin.voter_panel_agg_ingest handshake.
    repo_root = Path(__file__).resolve().parents[3]
    if not (repo_root / "companions" / "state_admin" / "voter_panel_agg_ingest.py").is_file():
        pytest.skip("Standalone partner-kit checkout outside eavs_clc monorepo")

    # Prepare 6 tampered copies of clean_dir.
    def _clone(label: str) -> Path:
        dst = tmp_path / f"tamper_{label}"
        shutil.copytree(clean_dir, dst)
        return dst

    # Tamper 1: Inject PII column voter_name into Parquet (with updated ODCS + receipt so PII guard
    # itself is what triggers fail-closed rejection).
    d1 = _clone("1_pii")
    t1_p1 = d1 / "county_status_transitions.parquet"
    tbl1 = pq.read_table(t1_p1)
    tbl1_pii = tbl1.append_column(
        pa.field("voter_name", pa.string(), nullable=False),
        pa.array(["Jane Doe"] * tbl1.num_rows, type=pa.string()),
    )
    pq.write_table(tbl1_pii, t1_p1)
    odcs1_path = t1_p1.with_suffix(".odcs.json")
    odcs1 = json.loads(odcs1_path.read_text(encoding="utf-8"))
    odcs1["schema"][0]["properties"].append(
        {"name": "voter_name", "logicalType": "string", "physicalType": "Utf8", "required": True}
    )
    odcs1_path.write_text(json.dumps(odcs1, indent=2) + "\n", encoding="utf-8")
    _resign_receipt(t1_p1)

    # Tamper 2: Mutate an unsuppressed cell to voter_count = 7 (< 11) with re-signed receipt.
    d2 = _clone("2_small_cell")
    t1_p2 = d2 / "county_status_transitions.parquet"
    rows2 = pq.read_table(t1_p2).to_pylist()
    for r in rows2:
        if not r["is_suppressed"] and r["voter_count"] and r["voter_count"] >= 11:
            r["voter_count"] = 7
            break
    pq.write_table(pa.Table.from_pylist(rows2, schema=pq.read_schema(t1_p2)), t1_p2)
    _resign_receipt(t1_p2)

    # Tamper 3: Mutate 1 byte of Parquet to break sibling SHA-256 receipt.
    d3 = _clone("3_sha256")
    t1_p3 = d3 / "county_status_transitions.parquet"
    raw_bytes = bytearray(t1_p3.read_bytes())
    raw_bytes[len(raw_bytes) // 2] ^= 0x01
    t1_p3.write_bytes(bytes(raw_bytes))

    # Tamper 4: Set invalid cohort_group = "unknown" with re-signed receipt.
    d4 = _clone("4_cohort")
    t1_p4 = d4 / "county_status_transitions.parquet"
    rows4 = pq.read_table(t1_p4).to_pylist()
    rows4[0]["cohort_group"] = "unknown"
    pq.write_table(pa.Table.from_pylist(rows4, schema=pq.read_schema(t1_p4)), t1_p4)
    _resign_receipt(t1_p4)

    # Tamper 5: Inject malformed county_fips_2022 = "123456" (6 digits) with re-signed receipt.
    d5 = _clone("5_fips")
    t1_p5 = d5 / "county_status_transitions.parquet"
    rows5 = pq.read_table(t1_p5).to_pylist()
    rows5[0]["county_fips_2022"] = "123456"
    pq.write_table(pa.Table.from_pylist(rows5, schema=pq.read_schema(t1_p5)), t1_p5)
    _resign_receipt(t1_p5)

    # Tamper 6: Corrupt .odcs.json sidecar schema (type drift: string -> int64) so
    # verify_odcs_arrow_parity / assert_odcs_arrow_parity fails closed before staging!
    d6 = _clone("6_odcs")
    odcs6_path = d6 / "county_status_transitions.odcs.json"
    odcs6 = json.loads(odcs6_path.read_text(encoding="utf-8"))
    odcs6["schema"][0]["properties"][0]["logicalType"] = "integer"
    odcs6["schema"][0]["properties"][0]["logicalTypeOptions"] = {"format": "i64"}
    odcs6["schema"][0]["properties"][0]["physicalType"] = "Int64"
    odcs6_path.write_text(json.dumps(odcs6, indent=2) + "\n", encoding="utf-8")

    # Execute full handshake + all 6 tampered drills inside eavs_clc's real ingestor in one call.
    probe_script = f"""
import json
from pathlib import Path
from companions.odcs import verify_odcs_arrow_parity
from companions.state_admin import voter_panel_agg_ingest as vpa

clean_dir = Path({str(clean_dir)!r})
data_dir = Path({str(tmp_path / "staged_clean")!r})

# 0. Verify partner-kit .odcs.json passes verify_odcs_arrow_parity with 0 errors.
for tbl_name, fname in vpa.TABLE_FILENAMES.items():
    pq_p = clean_dir / fname
    if pq_p.is_file():
        contract = json.loads(pq_p.with_suffix(".odcs.json").read_text(encoding="utf-8"))
        errs = verify_odcs_arrow_parity(pq_p, contract, table_name=tbl_name)
        assert errs == [], f"ODCS parity errors on {{tbl_name}}: {{errs}}"

# Clean ingest MUST succeed with 0 errors and stage all 4 tables.
res = vpa.ingest_voter_panel_aggregates(input_dir=clean_dir, data_dir=data_dir)
assert len(res.artifacts) == 4, f"Expected 4 ingested tables, got {{res.artifacts}}"

# All 6 tampered directories MUST fail closed before staging ANY output!
drills = [
    ("1_pii", Path({str(d1)!r}), "PII guard blocked"),
    ("2_small_cell", Path({str(d2)!r}), "min_unsuppressed_cell >= 11 violated"),
    ("3_sha256", Path({str(d3)!r}), "SHA-256 mismatch"),
    ("4_cohort", Path({str(d4)!r}), "invalid cohort_group"),
    ("5_fips", Path({str(d5)!r}), "Malformed county FIPS"),
    ("6_odcs", Path({str(d6)!r}), "ODCS"),
]
for label, tdir, expected_substr in drills:
    stage_dir = Path({str(tmp_path)!r}) / f"stage_{{label}}"
    try:
        vpa.ingest_voter_panel_aggregates(input_dir=tdir, data_dir=stage_dir)
    except Exception as exc:
        msg = str(exc)
        assert expected_substr.lower() in msg.lower(), (
            f"Drill {{label}} raised unexpected error: {{msg!r}} (expected {{expected_substr!r}})"
        )
        assert not (stage_dir / "external").exists(), (
            f"Drill {{label}} wrote staged output despite failure!"
        )
    else:
        raise AssertionError(f"Drill {{label}} unexpectedly SUCCEEDED instead of failing closed!")

print("F5_HANDSHAKE_OK")
"""
    proc = _run_eavs_ingestor_probe(repo_root, probe_script)
    assert proc.returncode == 0, (
        f"F5 handshake failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
    assert "F5_HANDSHAKE_OK" in proc.stdout
