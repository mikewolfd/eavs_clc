"""Empirical non-regression invariants against locally built real EAVS + connector Parquets.

This suite auto-skips cleanly whenever built real EAVS artifacts (`cleaned/timeseries.parquet`
and `processed/build_manifest.json`) are absent from `resolve_data_dir()` (such as in offline
GitHub Actions CI or a fresh worktree), and automatically runs locally whenever `data/` (or
`$EAVS_DATA_DIR`) has been built.
"""

from __future__ import annotations

import json
from pathlib import Path
import re

import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.config import resolve_data_dir
from eavs.io import file_sha256
from eavs.policy_survey import ERIC_DERIVED_COLUMNS
from eavs.provenance import load_upstream_errata
from medsl.clean import summarize_eavs_medsl_coverage

pytestmark = pytest.mark.real_data

_SHA_HEX_RE = re.compile(r"^[0-9a-f]{40}$")
_SHARED_TABLEAU_RATE_PAIRS: tuple[tuple[str, str], ...] = (
    ("Applicants", "reg_rejection_rate"),
    ("Applicants (New + Rejected)", "reg_rejection_rate_new_applicants"),
    ("Applicants (Excl Updates)", "reg_rejection_rate_excl_updates"),
    ("Mail Rejected", "mail_rejection_rate"),
    ("Provisional Rejected", "provisional_rejection_rate"),
    ("Purged (EAC)", "purge_rate"),
)
_CONFNOTC_OUTCOME_COLS: tuple[str, ...] = (
    "confnotc_unreturned_share",
    "confnotc_undeliverable_share",
    "confnotc_nochange_share",
    "confnotc_update_share",
)


@pytest.fixture(scope="module")
def real_data_dir() -> Path:
    """Resolve `data_dir` at test time and auto-skip cleanly when real EAVS outputs are absent."""
    data_dir = resolve_data_dir()
    ts_path = data_dir / "cleaned" / "timeseries.parquet"
    manifest_path = data_dir / "processed" / "build_manifest.json"
    if not ts_path.is_file() or not manifest_path.is_file():
        pytest.skip("Real built EAVS data not present in data_dir")
    return data_dir


def _assert_no_unflagged_partition_sum_gt_one(
    df: pd.DataFrame,
    share_cols: tuple[str, ...],
    flag_col: str,
    *,
    tol: float = 1e-9,
) -> None:
    """Assert zero rows have partition sum > 1 + tol without `flag_col == True`."""
    parts = pd.DataFrame(
        {c: pd.to_numeric(df[c], errors="coerce").astype("float64") for c in share_cols},
        index=df.index,
    )
    has_any = parts.notna().any(axis=1)
    total = parts.fillna(0.0).sum(axis=1)
    flagged = df[flag_col].fillna(False).astype(bool)
    unflagged = df.loc[has_any & (total > 1.0 + tol) & (~flagged)]
    assert unflagged.empty, (
        f"Unflagged partition sum > 1.0 for {share_cols} ({flag_col}):\n"
        f"{unflagged[['Year', 'State_Abbr', *share_cols, flag_col]]}"
    )


# ---------------------------------------------------------------------------
# A. Build manifest & disk parity
# ---------------------------------------------------------------------------


def test_build_manifest_disk_and_errata_parity(real_data_dir: Path) -> None:
    """`build_manifest.json` matches errata count, disk files, SHA-256 digests, and Parquet meta."""
    manifest_path = real_data_dir / "processed" / "build_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    git_sha = str(manifest.get("git_sha") or "")
    assert _SHA_HEX_RE.match(git_sha), f"Expected 40-char hex git_sha, got {git_sha!r}"

    expected_errata_count = len(load_upstream_errata())
    recorded_errata_count = int(manifest["upstream_errata"]["entry_count"])
    assert expected_errata_count >= 16
    assert recorded_errata_count == expected_errata_count

    inputs = manifest.get("inputs", [])
    outputs = manifest.get("outputs", [])
    assert inputs, "build_manifest.json inputs list must not be empty"
    assert outputs, "build_manifest.json outputs list must not be empty"

    for entry in inputs:
        path = real_data_dir / str(entry["name"])
        assert path.is_file(), f"Manifest input missing on disk: {path}"
        assert path.stat().st_size == int(entry["size_bytes"]), f"Size mismatch for {entry['name']}"
        assert file_sha256(path) == entry["sha256"], f"SHA-256 mismatch for input {entry['name']}"

    for entry in outputs:
        path = real_data_dir / str(entry["name"])
        assert path.is_file(), f"Manifest output missing on disk: {path}"
        assert path.stat().st_size == int(entry["size_bytes"]), f"Size mismatch for {entry['name']}"
        assert file_sha256(path) == entry["sha256"], f"SHA-256 mismatch for output {entry['name']}"
        if path.suffix.lower() == ".parquet":
            meta = pq.read_metadata(path)
            assert int(meta.num_rows) == entry["row_count"], (
                f"Parquet row_count mismatch for {entry['name']}: "
                f"disk={meta.num_rows} vs manifest={entry['row_count']}"
            )
            assert int(meta.num_columns) == entry["col_count"], (
                f"Parquet col_count mismatch for {entry['name']}: "
                f"disk={meta.num_columns} vs manifest={entry['col_count']}"
            )


# ---------------------------------------------------------------------------
# B. state_rates.parquet <-> tableau_rates.parquet exact parity & guards
# ---------------------------------------------------------------------------


def test_state_rates_and_tableau_rates_exact_parity(real_data_dir: Path) -> None:
    """`state_rates.parquet` and `tableau_rates.parquet` match to <= 1e-12 across all 6 metrics."""
    sr = pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet")
    tb = pd.read_parquet(real_data_dir / "processed" / "tableau" / "tableau_rates.parquet")

    sr_idx = sr.set_index(["Year", "State_Abbr"])
    expected_keys = set(sr_idx.index.tolist())

    for tb_metric, sr_col in _SHARED_TABLEAU_RATE_PAIRS:
        sub = tb[tb["Metric"] == tb_metric]
        seen_keys: set[tuple[int, str]] = set()
        for (yr, st), grp in sub.groupby(["Year", "State_Abbr"], sort=False):
            key = (int(yr), str(st))
            seen_keys.add(key)
            assert key in sr_idx.index, f"Key {key} in tableau_rates missing from state_rates"

            sr_cov = sr_idx.loc[key, f"{sr_col}_coverage_share"]
            tb_cov = grp["State_Coverage_Share"].iloc[0]
            if pd.isna(sr_cov):
                assert pd.isna(tb_cov), f"{tb_metric} {key} coverage mismatch: {tb_cov} vs NA"
            else:
                assert float(tb_cov) == pytest.approx(float(sr_cov), abs=1e-12), (
                    f"{tb_metric} {key} coverage mismatch: {tb_cov} vs {sr_cov}"
                )

            sr_val = sr_idx.loc[key, sr_col]
            meets = bool(grp["Meets_Coverage_Threshold"].iloc[0])
            if meets and grp["Denominator"].notna().any():
                tb_val = float(grp["Numerator"].sum() / grp["Denominator"].sum())
                assert not pd.isna(sr_val), f"Expected non-null {sr_col} for {key}"
                assert tb_val == pytest.approx(float(sr_val), abs=1e-12), (
                    f"{tb_metric}/{sr_col} {key} parity drift: {tb_val} vs {sr_val}"
                )
            else:
                assert pd.isna(sr_val), (
                    f"Expected NA {sr_col} for {key} when tableau is suppressed, got {sr_val}"
                )
        assert seen_keys == expected_keys, (
            f"Key mismatch between tableau & state_rates: {tb_metric}"
        )


def test_state_rates_algebraic_and_fallback_invariants(real_data_dir: Path) -> None:
    """Zero active>total registration inversions; ND fallback False; UT 2022 actv coverage."""
    sr = pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet")
    both = sr["registration_rate"].notna() & sr["active_registration_rate"].notna()
    inversions = sr.loc[both & (sr["active_registration_rate"] > sr["registration_rate"] + 1e-12)]
    assert inversions.empty, (
        f"Found active_registration_rate > registration_rate inversions:\n"
        f"{inversions[['Year', 'State_Abbr', 'registration_rate', 'active_registration_rate']]}"
    )

    sr_idx = sr.set_index(["Year", "State_Abbr"])
    for yr in (2020, 2022, 2024):
        assert bool(sr_idx.loc[(yr, "ND"), "uses_regist_tot_fallback"]) is False

    ut_2022_cov = float(sr_idx.loc[(2022, "UT"), "turnout_rate_regist_actv_metric_coverage_share"])
    assert ut_2022_cov >= 0.991


# ---------------------------------------------------------------------------
# C. Active-sibling partition publishability floors & sum bounds
# ---------------------------------------------------------------------------


def test_sdr_state_active_sibling_invariants(real_data_dir: Path) -> None:
    """SDR state table preserves single-sibling states, dual-sibling sums, and -99 telemetry."""
    sdr = pd.read_parquet(real_data_dir / "processed" / "modules" / "sdr_state.parquet")
    assert int(sdr["sdr_election_day_share"].notna().sum()) >= 60
    assert int(sdr["sdr_non_election_day_share"].notna().sum()) >= 58

    sdr_idx = sdr.set_index(["Year", "State_Abbr"])
    for key in ((2020, "NH"), (2022, "NH"), (2024, "NH"), (2020, "CT"), (2022, "CT")):
        assert pd.notna(sdr_idx.loc[key, "sdr_election_day_share"]), f"Missing SDR ED share: {key}"
    for key in ((2020, "NE"), (2022, "NE"), (2024, "NE"), (2024, "NC")):
        assert pd.notna(sdr_idx.loc[key, "sdr_non_election_day_share"]), (
            f"Missing SDR non-ED share: {key}"
        )

    for key in ((2020, "WY"), (2020, "CA"), (2022, "CA"), (2022, "IL")):
        row = sdr_idx.loc[key]
        ed = float(row["sdr_election_day_share"])
        noed = float(row["sdr_non_election_day_share"])
        assert ed + noed == pytest.approx(1.0, abs=1e-6), f"Dual SDR sum != 1.0 for {key}"
        assert bool(row["sdr_rate_exceeds_one_flag"]) is False

    assert float(sdr_idx.loc[(2020, "WY"), "sdr_election_day_share_not_available_share"]) >= 0.12
    _assert_no_unflagged_partition_sum_gt_one(
        sdr,
        ("sdr_election_day_share", "sdr_non_election_day_share"),
        "sdr_rate_exceeds_one_flag",
    )


def test_confirmation_notices_state_active_sibling_and_eric_invariants(
    real_data_dir: Path,
) -> None:
    """Confirmation notices preserve single/multi-sibling outcomes, OH 2024 sum, ERIC, and -66."""
    cn = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "confirmation_notices_state.parquet"
    )
    assert int(cn["confnotc_unreturned_share"].notna().sum()) >= 85
    assert int(cn["confnotc_undeliverable_share"].notna().sum()) >= 85
    assert int(cn["confnotc_nochange_share"].notna().sum()) >= 85
    cn_2024 = cn[cn["Year"] == 2024]
    assert int(cn_2024["confnotc_update_share"].notna().sum()) >= 20

    for st in ("MD", "MO", "SC", "CO", "CA", "TX"):
        sub = cn[cn["State_Abbr"] == st]
        assert sub[list(_CONFNOTC_OUTCOME_COLS)].notna().any().any(), (
            f"Expected published confirmation-notice outcomes for {st}"
        )

    cn_idx = cn.set_index(["Year", "State_Abbr"])
    oh24 = cn_idx.loc[(2024, "OH")]
    oh_vals = [float(oh24[c]) for c in _CONFNOTC_OUTCOME_COLS]
    assert all(pd.notna(oh24[c]) for c in _CONFNOTC_OUTCOME_COLS)
    assert sum(oh_vals) <= 1.0 + 1e-9
    assert bool(oh24["confnotc_share_sum_exceeds_one_flag"]) is False

    oh_dna = [float(oh24[f"{c}_not_available_share"]) for c in _CONFNOTC_OUTCOME_COLS]
    assert all(v > 0.0 for v in oh_dna)
    for val in oh_dna[1:]:
        assert val == pytest.approx(oh_dna[0], abs=1e-12), (
            f"OH 2024 -99 share not uniform across 4 outcomes: {oh_dna}"
        )

    missing_eric = [c for c in ERIC_DERIVED_COLUMNS if c not in cn.columns]
    assert not missing_eric, f"Missing ERIC columns on confirmation_notices_state: {missing_eric}"

    _assert_no_unflagged_partition_sum_gt_one(
        cn, _CONFNOTC_OUTCOME_COLS, "confnotc_share_sum_exceeds_one_flag"
    )

    # Zero -66 inactive-cycle metric_coverage_share == 0.0 leaks on 2020/2022 confnotc_update_share.
    inactive_upd = cn[cn["Year"].isin([2020, 2022])]
    assert inactive_upd["confnotc_update_share"].isna().all()
    assert inactive_upd["confnotc_update_share_metric_coverage_share"].isna().all()


def test_uocava_state_active_sibling_invariants(real_data_dir: Path) -> None:
    """UOCAVA preserves ID 2022, CA 2020 matched disposition sum/-99, and ME 0.0 DNA share."""
    uoc = pd.read_parquet(real_data_dir / "processed" / "modules" / "uocava_state.parquet")
    assert int(uoc["uocava_count_rate"].notna().sum()) >= 150

    uoc_idx = uoc.set_index(["Year", "State_Abbr"])
    assert pd.notna(uoc_idx.loc[(2022, "ID"), "uocava_count_rate"])

    ca20 = uoc_idx.loc[(2020, "CA")]
    assert pd.notna(ca20["uocava_count_rate"]) and pd.notna(ca20["uocava_rejection_rate"])
    assert float(ca20["uocava_count_rate"]) + float(ca20["uocava_rejection_rate"]) <= 1.0 + 1e-9
    assert bool(ca20["uocava_rate_exceeds_one_flag"]) is False
    assert float(ca20["uocava_count_rate_not_available_share"]) == pytest.approx(
        float(ca20["uocava_rejection_rate_not_available_share"]), abs=1e-12
    )

    for yr in (2020, 2022, 2024):
        assert float(uoc_idx.loc[(yr, "ME"), "uocava_count_rate_not_available_share"]) == 0.0

    _assert_no_unflagged_partition_sum_gt_one(
        uoc,
        ("uocava_count_rate", "uocava_rejection_rate"),
        "uocava_rate_exceeds_one_flag",
    )


def test_mail_curing_state_active_sibling_and_cycle_guard_invariants(real_data_dir: Path) -> None:
    """Mail curing preserves IN/OH 2024, HI 2024 sum==1.0, and zero -66 pre-2024 leaks."""
    mc = pd.read_parquet(real_data_dir / "processed" / "modules" / "mail_curing_state.parquet")
    assert int(mc["mail_cure_rejection_rate"].notna().sum()) >= 25

    mc_idx = mc.set_index(["Year", "State_Abbr"])
    assert pd.notna(mc_idx.loc[(2024, "IN"), "mail_cure_rejection_rate"])
    assert pd.notna(mc_idx.loc[(2024, "OH"), "mail_cure_rejection_rate"])

    hi24 = mc_idx.loc[(2024, "HI")]
    assert pd.notna(hi24["mail_cure_success_rate"]) and pd.notna(hi24["mail_cure_rejection_rate"])
    assert float(hi24["mail_cure_success_rate"]) + float(
        hi24["mail_cure_rejection_rate"]
    ) == pytest.approx(1.0, abs=1e-6)
    assert bool(hi24["mail_cure_share_sum_exceeds_one_flag"]) is False

    _assert_no_unflagged_partition_sum_gt_one(
        mc,
        ("mail_cure_success_rate", "mail_cure_rejection_rate"),
        "mail_cure_share_sum_exceeds_one_flag",
    )

    # Zero -66 inactive-cycle metric_coverage_share == 0.0 leaks on 2020/2022 mail curing rates.
    pre_2024 = mc[mc["Year"] < 2024]
    assert pre_2024["mail_cure_success_rate_metric_coverage_share"].isna().all()
    assert pre_2024["mail_cure_rejection_rate_metric_coverage_share"].isna().all()


# ---------------------------------------------------------------------------
# D. Partial-denominator & weight -99 sentinel telemetry non-regression
# ---------------------------------------------------------------------------


def test_partial_denominator_and_weight_not_available_telemetry(real_data_dir: Path) -> None:
    """Voter-base fallback weights preserve partial-denominator/weight -99 sentinel shares."""
    mc_idx = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "mail_curing_state.parquet"
    ).set_index(["Year", "State_Abbr"])
    for st, floor in (("AR", 0.80), ("IL", 0.30), ("CA", 0.15), ("OH", 0.15)):
        assert float(mc_idx.loc[(2024, st), "mail_cure_success_rate_not_available_share"]) >= floor
        assert (
            float(mc_idx.loc[(2024, st), "mail_cure_rejection_rate_not_available_share"]) >= floor
        )

    pw_idx = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "equipment_pollworkers_state.parquet"
    ).set_index(["Year", "State_Abbr"])
    assert float(pw_idx.loc[(2024, "AL"), "new_pollworker_share_not_available_share"]) >= 0.40
    assert float(pw_idx.loc[(2024, "GA"), "new_pollworker_share_not_available_share"]) >= 0.25
    assert (
        float(pw_idx.loc[(2020, "AZ"), "in_person_voters_per_pollworker_not_available_share"])
        >= 0.65
    )
    assert (
        float(pw_idx.loc[(2020, "AZ"), "in_person_voters_per_pollworker_metric_coverage_share"])
        < 0.50
    )
    assert (
        float(pw_idx.loc[(2022, "AZ"), "in_person_voters_per_pollworker_not_available_share"])
        >= 0.55
    )

    sr_idx = pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet").set_index(
        ["Year", "State_Abbr"]
    )
    assert float(sr_idx.loc[(2022, "UT"), "turnout_rate_not_available_share"]) >= 0.10
    assert float(sr_idx.loc[(2022, "WV"), "mail_rejection_rate_not_available_share"]) >= 0.20
    assert float(sr_idx.loc[(2024, "UT"), "mail_rejection_rate_not_available_share"]) >= 0.05

    uoc_idx = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "uocava_state.parquet"
    ).set_index(["Year", "State_Abbr"])
    assert float(uoc_idx.loc[(2024, "AR"), "fpca_rejection_rate_not_available_share"]) >= 0.40
    assert float(uoc_idx.loc[(2022, "MT"), "fpca_rejection_rate_not_available_share"]) >= 0.30
    assert float(uoc_idx.loc[(2024, "SD"), "fpca_rejection_rate_not_available_share"]) >= 0.40


# ---------------------------------------------------------------------------
# E. Geo bridge & optional connector invariants
# ---------------------------------------------------------------------------


def test_geo_bridge_maine_synthetic_overrides(real_data_dir: Path) -> None:
    """Maine 23099* synthetic townships resolve to real counties with zero 23099 leakage."""
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    expected_me = {
        "2309999901": "23017",
        "2309999902": "23005",
        "2309999903": "23029",
        "2309999904": "23029",
        "2309999905": "23025",
    }
    for fips_code, expected_county in expected_me.items():
        sub = gb[gb["FIPSCode"] == fips_code]
        assert not sub.empty, f"Expected Maine rows for FIPSCode={fips_code}"
        assert set(sub["county_fips_2020"].dropna().astype(str)) == {expected_county}
        assert set(sub["county_fips_2022"].dropna().astype(str)) == {expected_county}

    assert int((gb["county_fips_2020"] == "23099").fillna(False).sum()) == 0
    assert int((gb["county_fips_2022"] == "23099").fillna(False).sum()) == 0


def test_connector_county_cvap_maine_unmasked_and_wi_vt_masked(real_data_dir: Path) -> None:
    """Maine consolidated counties are unmasked while WI & VT county CVAP remain masked."""
    cvap_path = real_data_dir / "enriched" / "census_context" / "cvap_5yr_county_2024.parquet"
    if not cvap_path.is_file():
        pytest.skip(f"Optional connector output not present: {cvap_path.name}")

    df = pd.read_parquet(cvap_path)
    rate_cols = (
        "county_registration_rate",
        "county_active_registration_rate",
        "county_turnout_rate_cvap",
    )
    me = df[df["county_fips_2022"].isin(["23003", "23017", "23021", "23029"])]
    assert set(me["county_fips_2022"].astype(str)) == {"23003", "23017", "23021", "23029"}
    assert me["county_rate_suppressed_reason"].isna().all()
    assert not me["is_partial_county_reporting"].fillna(False).any()
    for col in rate_cols:
        assert me[col].notna().all()
        assert (me[col] > 0.0).all()

    for st in ("WI", "VT"):
        sub = df[df["State_Abbr"] == st]
        assert not sub.empty, f"Expected {st} rows in county CVAP table"
        assert sub["county_rate_suppressed_reason"].notna().all()
        for col in rate_cols:
            assert sub[col].isna().all(), f"Expected masked {col} for {st}"


def test_connector_verified_voting_dre_audit_al_and_ok(real_data_dir: Path) -> None:
    """AL 2024 EAVS DRE count is NA (not 0); OK 2024 separates 0 standalone vs 77 hybrid."""
    audit_path = real_data_dir / "enriched" / "verified_voting_dre_audit_2024_state.parquet"
    if not audit_path.is_file():
        pytest.skip(f"Optional connector output not present: {audit_path.name}")

    df = pd.read_parquet(audit_path).set_index(["Year", "State_Abbr"])
    al = df.loc[(2024, "AL")]
    assert pd.isna(al["eavs_paperless_dre_count"]), (
        f"Expected AL 2024 eavs_paperless_dre_count to be NA, got {al['eavs_paperless_dre_count']}"
    )

    ok = df.loc[(2024, "OK")]
    assert int(ok["verifier_standalone_paperless_dre_count"]) == 0
    assert int(ok["verifier_hybrid_paperless_dre_count"]) == 77


def test_connector_medsl_turnout_match_ratios(real_data_dir: Path) -> None:
    """MEDSL 50-state+DC and NH turnout match ratios stay >= 0.999 across 2020 and 2024."""
    medsl_path = real_data_dir / "enriched" / "eavs_medsl_presidential.parquet"
    if not medsl_path.is_file():
        pytest.skip(f"Optional connector output not present: {medsl_path.name}")

    medsl_df = pd.read_parquet(medsl_path)
    ts_df = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet",
        columns=["Year", "State_Abbr", "turnout_tot"],
    )
    cov = summarize_eavs_medsl_coverage(medsl_df, ts_df, years=(2020, 2024)).set_index("Year")
    for yr in (2020, 2024):
        assert float(cov.loc[yr, "turnout_match_share"]) >= 0.999
        nh_total = float(
            ts_df.loc[(ts_df["Year"] == yr) & (ts_df["State_Abbr"] == "NH"), "turnout_tot"].sum()
        )
        nh_matched = float(
            medsl_df.loc[
                (medsl_df["Year"] == yr)
                & (medsl_df["State_Abbr"] == "NH")
                & (medsl_df["medsl_matched"].fillna(False)),
                "turnout_tot",
            ].sum()
        )
        assert nh_total > 0.0
        assert (nh_matched / nh_total) >= 0.999
