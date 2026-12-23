"""Empirical non-regression invariants against locally built real EAVS + connector Parquets.

This suite auto-skips cleanly whenever built real EAVS artifacts (`cleaned/timeseries.parquet`
and `processed/build_manifest.json`) are absent from `resolve_data_dir()` (such as in offline
GitHub Actions CI or a fresh worktree), and automatically runs locally whenever `data/` (or
`$EAVS_DATA_DIR`) has been built.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from census_context.cvap_county import join_county_cvap_to_eavs
from census_context.openfema import join_openfema_to_eavs
from census_context.sec203 import join_sec203_to_eavs
import eavs
from eavs.aggregate import (
    MIN_COVERAGE_SHARE,
    combine_rate_sentinels,
    compute_excl_updates_denom,
    compute_matched_coverage,
    compute_new_app_denom,
    compute_provisional_denom_sentinel,
    compute_provisional_denominator,
    compute_provisional_weight,
    reconcile_not_applicable_reg_rej,
)
from eavs.config import resolve_data_dir
from eavs.io import col_nonneg, file_sha256
from eavs.policy_survey import ERIC_DERIVED_COLUMNS
from eavs.provenance import (
    CONNECTOR_CURATED_ASSET_REL_PATHS,
    CURATED_ASSET_REL_PATHS,
    collect_manifest_files,
    load_upstream_errata,
)
from eavs.sentinels import (
    PURE_STRING_SENTINEL_RE,
    SENTINEL_MATRIX_KEY_COLUMNS,
    filter_sentinel_ledger_by_years,
    sentinel_series_for_column,
)
from eavs.state_topic_metrics import (
    compute_all_state_topic_ratios,
    compute_confirmation_notice_metrics,
    compute_dropbox_metrics,
    compute_equipment_and_pollworker_metrics,
    compute_mail_curing_metrics,
    compute_sdr_metrics,
    compute_uocava_metrics,
)
from medsl.clean import summarize_eavs_medsl_coverage
import usda_ers
from usda_ers.clean import ERSCT_2025_TYPOLOGY_COLS, combine_ers_datasets, merge_ERS_to_EAVS

pytestmark = pytest.mark.real_data

_SHA_HEX_RE = re.compile(r"^[0-9a-f]{40}$")
_CONFNOTC_OUTCOME_COLS: tuple[str, ...] = (
    "confnotc_unreturned_share",
    "confnotc_undeliverable_share",
    "confnotc_nochange_share",
    "confnotc_update_share",
)
_EXPECTED_ME_SYNTHETIC_COUNTIES: dict[str, str] = {
    "2309999901": "23017",
    "2309999902": "23005",
    "2309999903": "23029",
    "2309999904": "23029",
    "2309999905": "23025",
}
_SCORECARD_ASKED_SHARES: tuple[str, ...] = (
    "reported_share",
    "not_available_share",
    "not_applicable_share",
    "valid_skip_share",
    "blank_and_anomaly_share",
)
_SCORECARD_APPLICABLE_SHARES: tuple[str, ...] = (
    "reported_of_applicable_share",
    "not_available_of_applicable_share",
    "blank_and_anomaly_of_applicable_share",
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


@pytest.fixture(scope="module")
def real_topic_tables(real_data_dir: Path) -> dict[str, pd.DataFrame]:
    """Compute in-memory state-topic metrics once from real cleaned EAVS artifacts."""
    ts = pd.read_parquet(real_data_dir / "cleaned" / "timeseries.parquet")
    sent_path = real_data_dir / "cleaned" / "timeseries_sentinels.parquet"
    sent = pd.read_parquet(sent_path) if sent_path.is_file() else None
    ps_path = real_data_dir / "cleaned" / "policy_survey.parquet"
    ps = pd.read_parquet(ps_path) if ps_path.is_file() else None

    uocava, _ = compute_uocava_metrics(ts, sentinels=sent, years=(2020, 2022, 2024))
    mail_curing = compute_mail_curing_metrics(ts, sentinels=sent, years=(2022, 2024))
    dropbox = compute_dropbox_metrics(ts, sentinels=sent, years=(2022, 2024))
    notices, notice_reasons = compute_confirmation_notice_metrics(
        ts, sentinels=sent, policy_survey=ps, years=(2020, 2022, 2024)
    )
    sdr = compute_sdr_metrics(ts, sentinels=sent, years=(2020, 2022, 2024))
    equipment = compute_equipment_and_pollworker_metrics(
        ts, sentinels=sent, years=(2020, 2022, 2024)
    )
    ratios_bundle = compute_all_state_topic_ratios(ts, sentinels=sent, years=(2020, 2022, 2024))
    return {
        "uocava": uocava,
        "mail_curing": mail_curing,
        "dropbox": dropbox,
        "confirmation_notices": notices,
        "confirmation_notice_reasons": notice_reasons,
        "sdr": sdr,
        "equipment_pollworkers": equipment,
        **{f"ratios_{k}": v for k, v in ratios_bundle.items()},
    }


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
    assert manifest.get("git_dirty") is False, (
        f"Expected clean git_dirty=False, got {manifest.get('git_dirty')!r}"
    )
    assert manifest.get("package_version") == "0.3.0", (
        f"Expected package_version=='0.3.0', got {manifest.get('package_version')!r}"
    )

    curated_assets = manifest.get("curated_assets", {})
    tiers = manifest.get("manifest_tiers")
    include_connectors = (
        "tier_a" in tiers
        if isinstance(tiers, list)
        else bool(manifest.get("with_connectors", False))
    )
    expected_curated = (
        (*CURATED_ASSET_REL_PATHS, *CONNECTOR_CURATED_ASSET_REL_PATHS)
        if include_connectors
        else CURATED_ASSET_REL_PATHS
    )
    assert isinstance(curated_assets, dict) and len(curated_assets) == len(expected_curated)
    assert set(curated_assets.keys()) == set(expected_curated)
    pkg_dirs = {
        "eavs": Path(eavs.__file__).resolve().parent,
        "usda_ers": Path(usda_ers.__file__).resolve().parent,
    }
    for rel_path, meta in curated_assets.items():
        pkg_name, inner = str(rel_path).split("/", 1)
        asset_path = pkg_dirs[pkg_name] / inner
        assert asset_path.is_file(), f"Curated asset missing on disk: {asset_path}"
        assert asset_path.stat().st_size == int(meta["bytes"]), (
            f"Size mismatch for curated asset {rel_path}"
        )
        assert file_sha256(asset_path) == meta["sha256"], (
            f"SHA-256 mismatch for curated asset {rel_path}"
        )

    expected_errata_count = len(load_upstream_errata())
    recorded_errata_count = int(manifest["upstream_errata"]["entry_count"])
    assert expected_errata_count >= 20
    assert recorded_errata_count == expected_errata_count

    inputs = manifest.get("inputs", [])
    outputs = manifest.get("outputs", [])
    assert inputs, "build_manifest.json inputs list must not be empty"
    assert outputs, "build_manifest.json outputs list must not be empty"

    # Reverse disk -> manifest parity: zero unmanifested files within build scope.
    discovered_inputs, discovered_outputs = collect_manifest_files(
        real_data_dir,
        exclude_paths=(manifest_path,),
        include_connectors=bool(manifest.get("with_connectors", True)),
        manifest_tiers=manifest.get("manifest_tiers"),
    )
    manifest_input_names = {str(entry["name"]) for entry in inputs}
    manifest_output_names = {str(entry["name"]) for entry in outputs}
    assert set(discovered_inputs) == manifest_input_names, (
        "Disk vs manifest input mismatch: "
        f"only_on_disk={sorted(set(discovered_inputs) - manifest_input_names)}, "
        f"only_in_manifest={sorted(manifest_input_names - set(discovered_inputs))}"
    )
    assert set(discovered_outputs) == manifest_output_names, (
        "Disk vs manifest output mismatch: "
        f"only_on_disk={sorted(set(discovered_outputs) - manifest_output_names)}, "
        f"only_in_manifest={sorted(manifest_output_names - set(discovered_outputs))}"
    )

    for entry in inputs:
        path = real_data_dir / str(entry["name"])
        assert path.is_file(), f"Manifest input missing on disk: {path}"
        if os.name == "posix":
            assert (os.stat(path).st_mode & 0o444) == 0o444, (
                f"Manifest input not world-readable: {entry['name']}"
            )
        assert path.stat().st_size == int(entry["size_bytes"]), f"Size mismatch for {entry['name']}"
        assert file_sha256(path) == entry["sha256"], f"SHA-256 mismatch for input {entry['name']}"

    for entry in outputs:
        path = real_data_dir / str(entry["name"])
        assert path.is_file(), f"Manifest output missing on disk: {path}"
        if os.name == "posix":
            assert (os.stat(path).st_mode & 0o444) == 0o444, (
                f"Manifest output not world-readable: {entry['name']}"
            )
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
# B. timeseries.parquet <-> state_rates.parquet pairwise-matched coverage & guards
# ---------------------------------------------------------------------------


def test_state_rates_pairwise_matched_coverage_invariants(real_data_dir: Path) -> None:
    """`state_rates.parquet` matches direct pairwise-matched `timeseries` recomputation <= 1e-12."""
    sr = pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet")
    years = sorted(pd.to_numeric(sr["Year"], errors="raise").astype(int).unique().tolist())
    ts = pd.read_parquet(real_data_dir / "cleaned" / "timeseries.parquet")
    sub = ts[ts["Year"].isin(years)].copy().reset_index(drop=True)
    sent_path = real_data_dir / "cleaned" / "timeseries_sentinels.parquet"
    sent_sub = (
        filter_sentinel_ledger_by_years(pd.read_parquet(sent_path), years)
        if sent_path.is_file()
        else None
    )

    sr_idx = sr.set_index(["Year", "State_Abbr"])
    expected_keys = set(sr_idx.index.tolist())

    regist_tot = col_nonneg(sub, "regist_tot").astype("float64")
    remov_tot = col_nonneg(sub, "remov_tot").astype("float64")
    reg_tot = col_nonneg(sub, "reg_tot").astype("float64")
    reg_rej_clean = col_nonneg(sub, "reg_rej").astype("float64")
    mail_ret = col_nonneg(sub, "mail_ret").astype("float64")
    mail_rej = col_nonneg(sub, "mail_rej_tot").astype("float64")
    prov_rej = col_nonneg(sub, "prov_rej").astype("float64")

    reg_tot_sent = sentinel_series_for_column(sub, "reg_tot", sub["reg_tot"], sent_sub)
    reg_rej_sent = sentinel_series_for_column(sub, "reg_rej", sub["reg_rej"], sent_sub)
    reg_valid_sent = sentinel_series_for_column(sub, "reg_valid", sub["reg_valid"], sent_sub)
    reg_updt_sent = sentinel_series_for_column(sub, "reg_updt", sub["reg_updt"], sent_sub)
    mail_ret_sent = sentinel_series_for_column(sub, "mail_ret", sub["mail_ret"], sent_sub)
    mail_rej_sent = sentinel_series_for_column(sub, "mail_rej_tot", sub["mail_rej_tot"], sent_sub)
    prov_rej_sent = sentinel_series_for_column(sub, "prov_rej", sub["prov_rej"], sent_sub)
    reg_rej = reconcile_not_applicable_reg_rej(sub, reg_rej_clean, reg_rej_sent).astype("float64")

    prov_denom = compute_provisional_denominator(sub).astype("float64")
    prov_weight = compute_provisional_weight(sub, prov_denom).astype("float64")
    prov_denom_sent = compute_provisional_denom_sentinel(sub, prov_denom, sent_sub)

    year_num = pd.to_numeric(sub["Year"], errors="raise")
    rate_specs = (
        (
            "reg_rejection_rate",
            reg_rej,
            reg_tot,
            reg_tot,
            "reg",
            combine_rate_sentinels(reg_rej_sent, reg_tot_sent),
            True,
            None,
        ),
        (
            "reg_rejection_rate_new_applicants",
            reg_rej,
            compute_new_app_denom(sub, reg_rej).astype("float64"),
            reg_tot,
            "reg",
            combine_rate_sentinels(
                reg_rej_sent, combine_rate_sentinels(reg_valid_sent, reg_tot_sent)
            ),
            True,
            None,
        ),
        (
            "reg_rejection_rate_excl_updates",
            reg_rej,
            compute_excl_updates_denom(sub).astype("float64"),
            reg_tot,
            "reg",
            combine_rate_sentinels(
                reg_rej_sent, combine_rate_sentinels(reg_updt_sent, reg_tot_sent)
            ),
            True,
            year_num < 2024,
        ),
        (
            "mail_rejection_rate",
            mail_rej,
            mail_ret,
            mail_ret,
            "mail",
            combine_rate_sentinels(mail_rej_sent, mail_ret_sent),
            True,
            None,
        ),
        (
            "provisional_rejection_rate",
            prov_rej,
            prov_denom,
            prov_weight,
            "prov",
            combine_rate_sentinels(prov_rej_sent, prov_denom_sent),
            True,
            None,
        ),
        (
            "purge_rate",
            remov_tot,
            regist_tot,
            regist_tot,
            None,
            None,
            False,
            None,
        ),
    )

    for (
        sr_col,
        numer_raw,
        denom_raw,
        weight_raw,
        zd_kind,
        comb_sent,
        strict_binom,
        not_cov,
    ) in rate_specs:
        nc = (
            not_cov.fillna(False).astype("bool")
            if not_cov is not None
            else pd.Series(False, index=sub.index, dtype="bool")
        )
        numer = numer_raw.mask(nc, np.nan)
        denom = denom_raw.mask(nc, np.nan)
        cov_w = weight_raw.mask(nc, np.nan)
        eff_sent = comb_sent.mask(nc, np.nan) if comb_sent is not None else None
        mc = compute_matched_coverage(
            sub,
            numer,
            denom,
            group_cols=["Year", "State_Abbr"],
            coverage_weight=cov_w,
            zero_denom_kind=zd_kind,
            numer_sentinel=eff_sent,
            min_coverage_share=MIN_COVERAGE_SHARE,
            exclude_numer_gt_denom=strict_binom,
        )
        if strict_binom:
            # Strict-binomial guard: zero matched N>D rows & zero -88/-99 VZD leaks.
            assert not (mc.both_ok & (numer > denom)).fillna(False).any(), (
                f"Matched N>D row leaked into {sr_col}"
            )
            if eff_sent is not None:
                vzd_sent_bad = mc.verified_zero & eff_sent.isin([-88.0, -99.0]).fillna(False)
                assert not vzd_sent_bad.any(), f"VZD -88/-99 sentinel leak in {sr_col}"

        grp_df = mc.group.set_index(["Year", "State_Abbr"])
        seen_keys: set[tuple[int, str]] = set()
        for (yr, st), row in grp_df.iterrows():
            key = (int(yr), str(st))
            seen_keys.add(key)
            assert key in sr_idx.index, f"Key {key} missing from state_rates for {sr_col}"
            is_inactive = sr_col == "reg_rejection_rate_excl_updates" and int(yr) < 2024
            sr_cov = sr_idx.loc[key, f"{sr_col}_coverage_share"]
            exp_cov = np.nan if is_inactive else row["coverage_share"]
            if pd.isna(exp_cov):
                assert pd.isna(sr_cov), f"{sr_col} {key} coverage mismatch: {sr_cov} vs NA"
            else:
                assert float(sr_cov) == pytest.approx(float(exp_cov), abs=1e-12), (
                    f"{sr_col} {key} coverage mismatch: {sr_cov} vs {exp_cov}"
                )

            sr_val = sr_idx.loc[key, sr_col]
            if (
                (not is_inactive)
                and bool(row["meets_coverage_threshold"])
                and pd.notna(row["mat_d"])
                and float(row["mat_d"]) > 0.0
            ):
                exp_val = float(row["mat_n"]) / float(row["mat_d"])
                assert pd.notna(sr_val), f"Expected non-null {sr_col} for {key}"
                assert float(sr_val) == pytest.approx(exp_val, abs=1e-12), (
                    f"{sr_col} {key} pairwise rate drift: {sr_val} vs {exp_val}"
                )
                if strict_binom:
                    assert 0.0 <= float(sr_val) <= 1.0, (
                        f"Strict-binomial rate {sr_col} out of [0, 1] for {key}: {sr_val}"
                    )
            else:
                assert pd.isna(sr_val), (
                    f"Expected NA {sr_col} for {key} when suppressed/inactive, got {sr_val}"
                )
        assert seen_keys == expected_keys, f"Key mismatch on {sr_col}"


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

    # AR 2020 mail_rejection_rate excludes binomial-exceeding Crawford/Lawrence anomalies (~4.66%).
    ar_2020_mail = float(sr_idx.loc[(2020, "AR"), "mail_rejection_rate"])
    assert 0.045 <= ar_2020_mail <= 0.048, (
        f"Expected AR 2020 mail_rejection_rate in [0.045, 0.048], got {ar_2020_mail}"
    )


# ---------------------------------------------------------------------------
# C. Active-sibling partition publishability floors & sum bounds (state_topic_metrics)
# ---------------------------------------------------------------------------


def test_sdr_state_active_sibling_invariants(real_topic_tables: dict[str, pd.DataFrame]) -> None:
    """SDR metrics preserve single-sibling states, dual-sibling sums, and -99 telemetry."""
    sdr = real_topic_tables["sdr"]
    assert int(sdr["sdr_election_day_share"].notna().sum()) >= 60
    assert int(sdr["sdr_non_election_day_share"].notna().sum()) >= 58

    sdr_idx = sdr.set_index(["Year", "State_Abbr"])
    sdr_ratios = real_topic_tables["ratios_sdr"]
    for key in ((2020, "NH"), (2022, "NH"), (2024, "NH"), (2020, "CT"), (2022, "CT")):
        assert pd.notna(sdr_idx.loc[key, "sdr_election_day_share"]), f"Missing SDR ED share: {key}"
        assert float(sdr_ratios.loc[key, "sdr_election_day_share"]) == pytest.approx(
            float(sdr_idx.loc[key, "sdr_election_day_share"]), abs=1e-12
        )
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


def test_confirmation_notices_active_sibling_and_eric_invariants(
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """Confirmation notices preserve single/multi-sibling outcomes, OH 2024 sum, ERIC, and -66."""
    cn = real_topic_tables["confirmation_notices"]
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
    assert not missing_eric, f"Missing ERIC columns on confirmation notices: {missing_eric}"

    _assert_no_unflagged_partition_sum_gt_one(
        cn, _CONFNOTC_OUTCOME_COLS, "confnotc_share_sum_exceeds_one_flag"
    )

    # Zero -66 inactive-cycle metric_coverage_share == 0.0 leaks on 2020/2022 confnotc_update_share.
    inactive_upd = cn[cn["Year"].isin([2020, 2022])]
    assert inactive_upd["confnotc_update_share"].isna().all()
    assert inactive_upd["confnotc_update_share_metric_coverage_share"].isna().all()

    # R6 VZD sentinel exclusion: 2020 ME confnotc_udeliv==-88 on confnotc_tot==0 is NOT VZD.
    me20 = cn_idx.loc[(2020, "ME")]
    assert float(me20["confnotc_undeliverable_share_voter_base_coverage_share"]) == pytest.approx(
        0.0, abs=1e-12
    )
    assert float(me20["confnotc_undeliverable_share_not_applicable_share"]) == pytest.approx(
        1.0, abs=1e-12
    )


def test_confirmation_notice_reasons_sentinels_and_conservation(
    real_data_dir: Path,
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """2024 confirmation-notice reasons preserve -99/-88 telemetry & missingness parity."""
    cnr = real_topic_tables["confirmation_notice_reasons"]
    assert not cnr.empty
    assert (cnr["Year"] >= 2024).all()
    cnr_idx = cnr.set_index(["State_Abbr", "reason_key"])

    for st in ("AL", "MO", "MS", "NC", "PA"):
        assert float(cnr_idx.loc[(st, "confrsn_undeliv"), "not_available_share"]) == pytest.approx(
            1.0, abs=1e-12
        )
        assert float(cnr_idx.loc[(st, "confrsn_moved"), "not_available_share"]) == pytest.approx(
            1.0, abs=1e-12
        )
    assert float(cnr_idx.loc[("MA", "confrsn_undeliv"), "not_available_share"]) == pytest.approx(
        1.0, abs=1e-12
    )
    assert float(cnr_idx.loc[("MA", "confrsn_moved"), "not_applicable_share"]) == pytest.approx(
        1.0, abs=1e-12
    )

    for reason in (
        "confrsn_incomp",
        "confrsn_license",
        "confrsn_nocontct",
        "confrsn_novote",
        "confrsn_routine",
        "confrsn_voterreq",
    ):
        row = cnr_idx.loc[("NH", reason)]
        assert float(row["not_applicable_share"]) == pytest.approx(1.0, abs=1e-12)
        assert float(row["voter_base_coverage_share"]) == pytest.approx(0.0, abs=1e-12)

    ar_non_other = cnr[(cnr["State_Abbr"] == "AR") & (cnr["reason_key"] != "confrsn_other")]
    assert not ar_non_other.empty
    assert (ar_non_other["not_available_share"] > 0.0).all()
    assert (ar_non_other["not_applicable_share"] > 0.0).all()

    gt1_states = set(cnr.loc[cnr["confrsn_sum_gt_one_flag"].fillna(False), "State_Abbr"])
    assert {"AZ", "MD", "OH", "OK"}.issubset(gt1_states)

    # Universal conservation against raw 2024 sentinel matrix + voter-base weights: zero positive-
    # weight non-Other state-reason rows with raw -88/-99 may collapse to 0.0 sentinel share.
    ts_24 = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet",
        columns=["eavs_row_id", "Year", "State_Abbr", "regist_tot", "turnout_tot", "confnotc_tot"],
    )
    ts_24 = ts_24[ts_24["Year"] == 2024]
    non_other_reasons = sorted(r for r in cnr["reason_key"].unique() if r != "confrsn_other")
    sent_24 = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries_sentinels.parquet",
        columns=["eavs_row_id", *non_other_reasons],
    )
    joined = ts_24.merge(sent_24, on="eavs_row_id", how="inner")
    pos_weight = (
        (pd.to_numeric(joined["confnotc_tot"], errors="coerce") > 0).fillna(False)
        | (pd.to_numeric(joined["regist_tot"], errors="coerce") > 0).fillna(False)
        | (pd.to_numeric(joined["turnout_tot"], errors="coerce") > 0).fillna(False)
    )
    leaks_88: list[tuple[str, str]] = []
    leaks_99: list[tuple[str, str]] = []
    for reason in non_other_reasons:
        col_s = pd.to_numeric(joined[reason], errors="coerce")
        st_88 = set(joined.loc[pos_weight & (col_s == -88), "State_Abbr"].astype(str))
        st_99 = set(joined.loc[pos_weight & (col_s == -99), "State_Abbr"].astype(str))
        for st in sorted(st_88):
            if float(cnr_idx.loc[(st, reason), "not_applicable_share"]) == 0.0:
                leaks_88.append((st, reason))
        for st in sorted(st_99):
            if float(cnr_idx.loc[(st, reason), "not_available_share"]) == 0.0:
                leaks_99.append((st, reason))
    assert not leaks_88, f"2024 confrsn -88 collapsed to 0.0: {leaks_88}"
    assert not leaks_99, f"2024 confrsn -99 collapsed to 0.0: {leaks_99}"


def test_uocava_active_sibling_and_anomalies_invariants(
    real_data_dir: Path,
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """UOCAVA preserves ID 2022, CA 2020 matched disposition sum/-99, ME 0.0 DNA, and anomalies."""
    uoc = real_topic_tables["uocava"]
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

    # ME FPCA sentinel shares: -88 in 2020 (not applicable) and -99 in 2022/2024 (not available).
    assert float(uoc_idx.loc[(2020, "ME"), "fpca_rejection_rate_not_applicable_share"]) == (
        pytest.approx(1.0, abs=1e-12)
    )
    for yr in (2022, 2024):
        assert float(uoc_idx.loc[(yr, "ME"), "fpca_rejection_rate_not_available_share"]) == (
            pytest.approx(1.0, abs=1e-12)
        )

    _assert_no_unflagged_partition_sum_gt_one(
        uoc,
        ("uocava_count_rate", "uocava_rejection_rate"),
        "uocava_rate_exceeds_one_flag",
    )

    # R6 VZD sentinel exclusion: AR 2024 rej_sign and WV 2022 rej_late/rej_sign fall below 80%.
    ar24 = uoc_idx.loc[(2024, "AR")]
    assert pd.isna(ar24["uocava_signature_rejection_share"])
    assert float(ar24["uocava_signature_rejection_share_coverage_share"]) < 0.80
    assert float(ar24["uocava_signature_rejection_share_not_available_share"]) >= 0.20

    wv22 = uoc_idx.loc[(2022, "WV")]
    assert pd.isna(wv22["uocava_late_rejection_share"])
    assert float(wv22["uocava_late_rejection_share_coverage_share"]) < 0.80
    assert pd.isna(wv22["uocava_signature_rejection_share"])
    assert float(wv22["uocava_signature_rejection_share_coverage_share"]) < 0.80

    # Surviving processed/modules/uocava_anomalies.parquet surfaces FPCA & year-masked FWAB hits.
    anoms = pd.read_parquet(real_data_dir / "processed" / "modules" / "uocava_anomalies.parquet")
    anom_types = set(anoms["anomaly_type"].astype(str).unique())
    assert {
        "fpca_rej_gt_fpca_tot",
        "fwab_count_gt_fwab_rec",
        "fwab_rej_gt_fwab_rec",
        "fwab_count_plus_rej_gt_fwab_rec",
    }.issubset(anom_types)
    fwab_rej_anoms = anoms[
        anoms["anomaly_type"].isin({"fwab_rej_gt_fwab_rec", "fwab_count_plus_rej_gt_fwab_rec"})
    ]
    assert not fwab_rej_anoms["Year"].isin([2018, 2024]).any()


def test_mail_curing_active_sibling_and_cycle_guard_invariants(
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """Mail curing preserves IN/OH 2024, HI 2024 sum==1.0, and zero -66 pre-2024 leaks."""
    mc = real_topic_tables["mail_curing"]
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

    # R6 VZD sentinel exclusion: KS 2024 mail_cure_tot==0 with -99 numerators is NOT verified zero.
    ks24 = mc_idx.loc[(2024, "KS")]
    for base in ("mail_cure_success_rate", "mail_cure_rejection_rate"):
        assert float(ks24[f"{base}_voter_base_coverage_share"]) == pytest.approx(0.0, abs=1e-12)
        assert float(ks24[f"{base}_not_available_share"]) == pytest.approx(1.0, abs=1e-12)


def test_dropbox_strict_binomial_ut_suppression_and_ks_retention(
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """R7: UT 2022/2024 dropbox_mail_return_share suppressed (<80% cov); KS 2022 stays published."""
    db_idx = real_topic_tables["dropbox"].set_index(["Year", "State_Abbr"])
    for yr in (2022, 2024):
        row = db_idx.loc[(yr, "UT")]
        assert pd.isna(row["dropbox_mail_return_share"]), (
            f"Expected UT {yr} dropbox_mail_return_share suppressed, "
            f"got {row['dropbox_mail_return_share']}"
        )
        assert float(row["dropbox_mail_return_share_coverage_share"]) < 0.80

    ks22 = db_idx.loc[(2022, "KS")]
    assert 0.28 <= float(ks22["dropbox_mail_return_share"]) <= 0.29
    assert float(ks22["dropbox_mail_return_share_coverage_share"]) >= 0.85


# ---------------------------------------------------------------------------
# D. Partial-denominator & weight -99 sentinel telemetry non-regression
# ---------------------------------------------------------------------------


def test_partial_denominator_and_weight_not_available_telemetry(
    real_data_dir: Path,
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """Voter-base fallback weights preserve partial-denominator/weight -99 sentinel shares."""
    mc_idx = real_topic_tables["mail_curing"].set_index(["Year", "State_Abbr"])
    for st, floor in (("AR", 0.80), ("IL", 0.30), ("CA", 0.15), ("OH", 0.15)):
        assert float(mc_idx.loc[(2024, st), "mail_cure_success_rate_not_available_share"]) >= floor
        assert (
            float(mc_idx.loc[(2024, st), "mail_cure_rejection_rate_not_available_share"]) >= floor
        )

    pw_idx = real_topic_tables["equipment_pollworkers"].set_index(["Year", "State_Abbr"])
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
    assert float(pw_idx.loc[(2022, "UT"), "paperless_dre_voter_share_not_available_share"]) >= 0.10

    sr_idx = pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet").set_index(
        ["Year", "State_Abbr"]
    )
    assert float(sr_idx.loc[(2022, "UT"), "turnout_rate_not_available_share"]) >= 0.10
    assert (
        float(sr_idx.loc[(2022, "CA"), "provisional_rejection_rate_not_available_share"]) >= 0.035
    )
    assert float(sr_idx.loc[(2022, "WV"), "mail_rejection_rate_not_available_share"]) >= 0.20
    assert float(sr_idx.loc[(2024, "UT"), "mail_rejection_rate_not_available_share"]) >= 0.05
    for yr in (2020, 2022, 2024):
        assert float(sr_idx.loc[(yr, "ME"), "provisional_rejection_rate_not_applicable_share"]) >= (
            0.99
        )
    assert float(sr_idx.loc[(2024, "SD"), "provisional_rejection_rate_not_available_share"]) >= 0.04
    # ME 2024 Pass-2 fallback weight catches UOCAVA-ME -99 non-zero telemetry (no 0.0 regression).
    assert float(sr_idx.loc[(2024, "ME"), "turnout_rate_not_available_share"]) >= 0.007
    assert float(sr_idx.loc[(2024, "ME"), "turnout_rate_regist_actv_not_available_share"]) >= 0.007
    assert float(sr_idx.loc[(2024, "ME"), "mail_rejection_rate_not_available_share"]) >= 0.007

    uoc_idx = real_topic_tables["uocava"].set_index(["Year", "State_Abbr"])
    assert float(uoc_idx.loc[(2024, "AR"), "fpca_rejection_rate_not_available_share"]) >= 0.40
    assert float(uoc_idx.loc[(2022, "MT"), "fpca_rejection_rate_not_available_share"]) >= 0.30
    assert float(uoc_idx.loc[(2024, "SD"), "fpca_rejection_rate_not_available_share"]) >= 0.40


def test_transparency_scorecard_state_jurisdiction_parity(real_data_dir: Path) -> None:
    """State and jurisdiction transparency scorecards match 1:1 with closed 1.0 partitions."""
    st = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "transparency_scorecard_state.parquet"
    )
    ju = pd.read_parquet(
        real_data_dir / "processed" / "modules" / "transparency_scorecard_jurisdiction.parquet"
    )
    assert not st.empty and not ju.empty

    rolled = ju.groupby(["Year", "State_Abbr"], as_index=False).agg(
        jurisdictions=("eavs_row_id", "count"),
        asked_cells=("n_asked", "sum"),
        applicable_cells=("n_applicable", "sum"),
        reported=("n_reported", "sum"),
        not_available=("n_not_available", "sum"),
        not_applicable=("n_not_applicable", "sum"),
        valid_skip=("n_valid_skip", "sum"),
        not_asked=("n_not_asked", "sum"),
        blank_plus_anomaly=("n_blank", "sum"),
    )
    merged = st.merge(rolled, on=["Year", "State_Abbr"], how="outer", suffixes=("_st", "_ju"))
    assert len(merged) == len(st) == len(rolled)
    for col in (
        "jurisdictions",
        "asked_cells",
        "applicable_cells",
        "reported",
        "not_available",
        "not_applicable",
        "valid_skip",
        "not_asked",
    ):
        assert int((merged[f"{col}_st"] - merged[f"{col}_ju"]).abs().max()) == 0, (
            f"State vs jurisdiction transparency scorecard count drift on {col}"
        )
    assert (
        int(
            ((merged["blank"] + merged["negative_anomaly"]) - merged["blank_plus_anomaly"])
            .abs()
            .max()
        )
        == 0
    )
    cell_sum = (
        st["reported"]
        + st["not_available"]
        + st["not_applicable"]
        + st["valid_skip"]
        + st["not_asked"]
        + st["negative_anomaly"]
        + st["blank"]
    )
    assert int((st["total_cells"] - cell_sum).abs().max()) == 0

    for label, df, asked_col, appl_col in (
        ("state", st, "asked_cells", "applicable_cells"),
        ("jurisdiction", ju, "n_asked", "n_applicable"),
    ):
        has_asked = df[asked_col] > 0
        asked_sum = df.loc[has_asked, list(_SCORECARD_ASKED_SHARES)].sum(axis=1)
        assert float((asked_sum - 1.0).abs().max()) <= 1e-9, f"{label} asked partition != 1.0"
        has_appl = df[appl_col] > 0
        appl_sum = df.loc[has_appl, list(_SCORECARD_APPLICABLE_SHARES)].sum(axis=1)
        assert float((appl_sum - 1.0).abs().max()) <= 1e-9, f"{label} applicable partition != 1.0"


def test_policy_survey_zero_negatives_and_2024_eric_count(real_data_dir: Path) -> None:
    """`policy_survey.parquet` has 0 negative numeric values and exactly 25 active ERIC states."""
    ps_path = real_data_dir / "cleaned" / "policy_survey.parquet"
    assert ps_path.is_file(), f"Missing core output: {ps_path}"
    ps = pd.read_parquet(ps_path)
    assert not ps.duplicated(subset=["Year", "State_Abbr"]).any()
    for col in ps.columns:
        if pd.api.types.is_numeric_dtype(ps[col]) and not pd.api.types.is_bool_dtype(ps[col]):
            assert not (ps[col] < 0).fillna(False).any(), (
                f"Negative value survived in policy_survey.{col}"
            )
    ps_2024 = ps[ps["Year"] == 2024]
    assert int(ps_2024["eric_member_election_day"].sum()) == 25


# ---------------------------------------------------------------------------
# D2. Universal conservation invariants (Sentinel matrix, state tables)
# ---------------------------------------------------------------------------


def test_universal_sentinel_matrix_conservation(real_data_dir: Path) -> None:
    """Wide int8 sentinel matrix is compact, lossless (>=550 cols), and 1:1 with missingness."""
    ts_ids = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet", columns=["eavs_row_id"]
    )
    sent_path = real_data_dir / "cleaned" / "timeseries_sentinels.parquet"
    assert sent_path.stat().st_size < 4 * 1024 * 1024, (
        f"Expected wide int8 sentinel matrix < 4 MB, got {sent_path.stat().st_size:,} bytes"
    )
    sent = pd.read_parquet(sent_path)
    assert len(sent) == len(ts_ids)
    assert sent["eavs_row_id"].tolist() == ts_ids["eavs_row_id"].tolist()

    data_cols = [c for c in sent.columns if c not in SENTINEL_MATRIX_KEY_COLUMNS]
    assert len(data_cols) >= 550, f"Expected >= 550 sentinel columns, got {len(data_cols)}"
    non_int8 = [c for c in data_cols if sent[c].dtype != pd.ArrowDtype(pa.int8())]
    assert not non_int8, f"Non-int8[pyarrow] sentinel columns: {non_int8[:10]}"

    miss = pd.read_parquet(real_data_dir / "cleaned" / "timeseries_missingness.parquet")
    miss_tot = miss.groupby("variable")[
        ["not_available", "not_applicable", "valid_skip", "not_asked"]
    ].sum()
    mismatches: list[tuple[str, tuple[int, int, int, int], tuple[int, int, int, int]]] = []
    for var, row in miss_tot.iterrows():
        if var in sent.columns:
            arr = sent[var].to_numpy(dtype=np.float64, na_value=np.nan)
            got = (
                int((arr == -99).sum()),
                int((arr == -88).sum()),
                int((arr == -77).sum()),
                int((arr == -66).sum()),
            )
        else:
            got = (0, 0, 0, 0)
        exp = (
            int(row["not_available"]),
            int(row["not_applicable"]),
            int(row["valid_skip"]),
            int(row["not_asked"]),
        )
        if got != exp:
            mismatches.append((str(var), got, exp))
    assert not mismatches, f"Sentinel matrix vs missingness mismatches: {mismatches[:10]}"

    # R7 string-sentinel conservation: zero surviving pure string sentinels in cleaned timeseries
    # AND all compound/variant string sentinels carry int8 codes in timeseries_sentinels.
    ts_str_cols = ("reg_com", "mail_rej_oth1_str", "pworker_recruit")
    ts_str = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet", columns=list(ts_str_cols)
    )
    for col in ts_str_cols:
        surviving = [
            v
            for v in ts_str[col].dropna().astype("string").unique().tolist()
            if PURE_STRING_SENTINEL_RE.match(str(v).strip())
        ]
        assert not surviving, f"Surviving uncleaned string sentinels in {col}: {surviving[:5]}"
        assert col in sent.columns, f"Expected string sentinel column {col} in timeseries_sentinels"
        assert sent[col].dtype == pd.ArrowDtype(pa.int8())
        assert int(sent[col].notna().sum()) > 0
    num_vars = set(miss["variable"].unique())
    str_sent_cols = [c for c in data_cols if c not in num_vars]
    total_str_codes = int(sum(sent[c].notna().sum() for c in str_sent_cols))
    assert total_str_codes >= 5_184_000, (
        f"Expected >= 5,184,000 recorded string sentinel cells (including 17,468 compound tokens), "
        f"got {total_str_codes:,}"
    )


def test_universal_state_table_sentinel_conservation(
    real_data_dir: Path,
    real_topic_tables: dict[str, pd.DataFrame],
) -> None:
    """Scan state_rates + every state_topic_metrics frame for sentinel bounds and <= 0.20 DNA."""
    named_tables: list[tuple[str, pd.DataFrame]] = [
        (
            "state_rates.parquet",
            pd.read_parquet(real_data_dir / "processed" / "state_rates.parquet"),
        ),
        ("uocava", real_topic_tables["uocava"]),
        ("mail_curing", real_topic_tables["mail_curing"]),
        ("dropbox", real_topic_tables["dropbox"]),
        ("confirmation_notices", real_topic_tables["confirmation_notices"]),
        ("confirmation_notice_reasons", real_topic_tables["confirmation_notice_reasons"]),
        ("sdr", real_topic_tables["sdr"]),
        ("equipment_pollworkers", real_topic_tables["equipment_pollworkers"]),
    ]
    for name, df in named_tables:
        dna_cols = [c for c in df.columns if c.endswith("not_available_share")]
        assert dna_cols, f"Expected sentinel share columns in {name}"
        for c99 in dna_cols:
            c88 = c99.replace("not_available_share", "not_applicable_share")
            s99 = pd.to_numeric(df[c99], errors="coerce")
            s88 = (
                pd.to_numeric(df[c88], errors="coerce")
                if c88 in df.columns
                else pd.Series(0.0, index=df.index, dtype="float64")
            )
            assert not ((s99 < -1e-12) | (s99 > 1.0 + 1e-12)).fillna(False).any(), (
                f"Out-of-bounds {c99} in {name}"
            )
            assert not ((s88 < -1e-12) | (s88 > 1.0 + 1e-12)).fillna(False).any(), (
                f"Out-of-bounds {c88} in {name}"
            )
            assert not ((s99.fillna(0.0) + s88.fillna(0.0)) > 1.0 + 1e-9).any(), (
                f"s99 + s88 > 1.0 for {c99}/{c88} in {name}"
            )
            base = (
                "share_of_notices"
                if c99 == "not_available_share"
                else c99.removesuffix("_not_available_share")
            )
            if base in df.columns:
                bad = df[df[base].notna() & (s99 > 0.20 + 1e-9)]
                assert bad.empty, (
                    f"Published rate {base} with not_available_share > 0.20 in {name}:\n"
                    f"{bad[['Year', 'State_Abbr', base, c99]]}"
                )


# ---------------------------------------------------------------------------
# E. Geo bridge & canonical external connector invariants
# ---------------------------------------------------------------------------


def test_geo_bridge_maine_synthetic_overrides(real_data_dir: Path) -> None:
    """Maine 23099* townships resolve to real counties across geo_bridge and timeseries."""
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    for fips_code, expected_county in _EXPECTED_ME_SYNTHETIC_COUNTIES.items():
        sub = gb[gb["FIPSCode"] == fips_code]
        assert not sub.empty, f"Expected Maine rows in geo_bridge for FIPSCode={fips_code}"
        assert set(sub["county_fips_2020"].dropna().astype(str)) == {expected_county}
        assert set(sub["county_fips_2022"].dropna().astype(str)) == {expected_county}

    assert int((gb["county_fips_2020"] == "23099").fillna(False).sum()) == 0
    assert int((gb["county_fips_2022"] == "23099").fillna(False).sum()) == 0

    df = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet", columns=["FIPSCode", "county_fips"]
    )
    assert int((df["county_fips"] == "23099").fillna(False).sum()) == 0, (
        "23099 county_fips leak in cleaned/timeseries.parquet"
    )
    for fips_code, expected_county in _EXPECTED_ME_SYNTHETIC_COUNTIES.items():
        sub = df[df["FIPSCode"] == fips_code]
        assert not sub.empty, f"Expected Maine rows in timeseries for FIPSCode={fips_code}"
        assert sub["county_fips"].notna().all(), f"Null county_fips on {fips_code} in timeseries"
        assert set(sub["county_fips"].astype(str)) == {expected_county}, (
            f"Wrong county_fips on {fips_code} in timeseries"
        )

    # Universal geography parity: zero unmapped rows in 2020-2024 AND zero contradictions between
    # timeseries.county_fips and eavs_geo_bridge.county_fips_2022 across all cycles.
    unmapped_recent = gb[(gb["Year"] >= 2020) & (gb["geo_resolution"] == "unmapped")]
    assert unmapped_recent.empty, f"Unmapped 2020-2024 geo_bridge rows:\n{unmapped_recent}"

    ts_geo = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet",
        columns=["eavs_row_id", "Year", "State_Abbr", "county_fips"],
    )
    geo_cmp = ts_geo.merge(gb[["eavs_row_id", "county_fips_2022"]], on="eavs_row_id", how="inner")
    assert len(geo_cmp) == len(ts_geo)
    mismatched_geo = geo_cmp[
        geo_cmp["county_fips"].astype("string").fillna("<NA>")
        != geo_cmp["county_fips_2022"].astype("string").fillna("<NA>")
    ]
    assert mismatched_geo.empty, (
        f"timeseries.county_fips vs geo_bridge.county_fips_2022 contradictions:\n"
        f"{mismatched_geo.head(10)}"
    )


def test_connector_county_cvap_maine_unmasked_and_wi_vt_masked(real_data_dir: Path) -> None:
    """Canonical `county_cvap_5yr.parquet` joins cleanly: ME unmasked, WI/VT masked, 0 inverse."""
    cvap_path = real_data_dir / "external" / "county_cvap_5yr.parquet"
    if not cvap_path.is_file():
        pytest.skip(f"Optional canonical source output not present: {cvap_path.name}")

    cvap_df = pd.read_parquet(cvap_path)
    ts = pd.read_parquet(real_data_dir / "cleaned" / "timeseries.parquet")
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    sent_path = real_data_dir / "cleaned" / "timeseries_sentinels.parquet"
    sent = pd.read_parquet(sent_path) if sent_path.is_file() else None
    df = join_county_cvap_to_eavs(cvap_df, ts, gb, year=2024, sentinels_df=sent)

    rate_cols = (
        "county_registration_rate",
        "county_active_registration_rate",
        "county_turnout_rate_cvap",
    )
    both = df["county_registration_rate"].notna() & df["county_active_registration_rate"].notna()
    inversions = df.loc[
        both & (df["county_active_registration_rate"] > df["county_registration_rate"] + 1e-12)
    ]
    assert inversions.empty, f"Found county active > total registration inversions:\n{inversions}"

    me = df[df["county_fips_2022"].isin(["23003", "23017", "23021", "23029"])]
    assert set(me["county_fips_2022"].astype(str)) == {"23003", "23017", "23021", "23029"}
    assert me["county_rate_suppressed_reason"].isna().all()
    assert not me["is_partial_county_reporting"].fillna(False).any()
    for col in rate_cols:
        assert me[col].notna().all()
        assert (me[col] > 0.0).all()

    for st in ("WI", "VT"):
        sub = df[df["State_Abbr"] == st]
        assert not sub.empty, f"Expected {st} rows in county CVAP join"
        assert sub["county_rate_suppressed_reason"].notna().all()
        for col in rate_cols:
            assert sub[col].isna().all(), f"Expected masked {col} for {st}"


def test_connector_usda_ers_ct_towns_pre2020_masking_and_maine_overrides(
    real_data_dir: Path,
) -> None:
    """Canonical USDA ERS Parquets join cleanly: 169/169 CT towns, 0 pre-2020 leaks, ME intact."""
    ers_proc = real_data_dir / "external" / "usda_ers" / "processed"
    measure_paths = (
        ers_proc / "RUCC" / "2023.parquet",
        ers_proc / "UIC" / "2024.parquet",
        ers_proc / "ERSCT" / "2025.parquet",
    )
    if not all(p.is_file() for p in measure_paths):
        pytest.skip("Optional canonical USDA ERS Parquets not present")

    ers_combined = combine_ers_datasets([pd.read_parquet(p) for p in measure_paths])
    ts = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet",
        columns=[
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
            "county_fips",
        ],
    )
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    enr = merge_ERS_to_EAVS(ers_combined, ts, geo_bridge_df=gb)

    ers_cols = (
        "rural_urban_continuum_code_2023",
        "rural_urban_continuum_desc_2023",
        "is_in_metro_2023",
        "urban_influence_code_2024",
        "urban_influence_desc_2024",
        "metro_2023",
        *ERSCT_2025_TYPOLOGY_COLS,
    )
    ct24 = enr[(enr["Year"] == 2024) & (enr["State_Abbr"] == "CT")]
    assert len(ct24) == 169
    for col in ers_cols:
        assert int(ct24[col].isna().sum()) == 0, f"CT 2024 null leak in ERS join.{col}"

    pre2020 = enr[enr["Year"] < 2020]
    assert not pre2020.empty
    for col in ers_cols:
        assert int(pre2020[col].notna().sum()) == 0, f"Pre-2020 non-null leak in ERS join.{col}"

    assert int((enr["county_fips"] == "23099").fillna(False).sum()) == 0
    assert int((enr["county_fips_2022"] == "23099").fillna(False).sum()) == 0
    for fips_code, expected_county in _EXPECTED_ME_SYNTHETIC_COUNTIES.items():
        sub = enr[enr["FIPSCode"] == fips_code]
        assert not sub.empty, f"Expected Maine rows in ERS join for FIPSCode={fips_code}"
        assert sub["county_fips"].notna().all(), f"Null county_fips on {fips_code} in ERS join"
        assert sub["county_fips_2022"].notna().all(), (
            f"Null county_fips_2022 on {fips_code} in ERS join"
        )
        assert set(sub["county_fips"].astype(str)) == {expected_county}
        assert set(sub["county_fips_2022"].astype(str)) == {expected_county}


def test_connector_sec203_exact_tier_match_counts(real_data_dir: Path) -> None:
    """Canonical `vra_sec203.parquet` matches exact 3-state, 232-county, 13-AK, & 86-MCD counts."""
    sec_path = real_data_dir / "external" / "vra_sec203.parquet"
    if not sec_path.is_file():
        pytest.skip(f"Optional canonical source output not present: {sec_path.name}")

    sec_df = pd.read_parquet(sec_path)
    ts = pd.read_parquet(
        real_data_dir / "cleaned" / "timeseries.parquet",
        columns=["eavs_row_id", "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"],
    )
    ts24 = ts[ts["Year"] == 2024].copy()
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    gb24 = gb[gb["Year"] == 2024].copy()
    df = join_sec203_to_eavs(sec_df, ts24, gb24)

    statewide_states = set(
        df.loc[df["sec203_statewide_covered"].fillna(False), "State_Abbr"].astype(str)
    )
    assert statewide_states == {"CA", "FL", "TX"}

    covered_non_ak_counties = (
        df.loc[df["sec203_county_covered"].fillna(False), "county_fips_2020"].dropna().nunique()
    )
    assert int(covered_non_ak_counties) == 232

    ak_rows = df[df["State_Abbr"] == "AK"]
    assert len(ak_rows) == 1
    assert ak_rows.iloc[0]["sec203_coverage_level"] == "statewide_ak_boroughs"
    assert int(ak_rows.iloc[0]["sec203_ak_covered_boroughs_count"]) == 13

    direct_mcds = int((df["sec203_coverage_level"] == "mcd").sum())
    assert direct_mcds == 82
    mi_partial = df[df["sec203_partial_county_mcd"].fillna(False)]
    assert set(mi_partial["county_fips_2020"].astype(str)) == {"26005", "26159", "26163"}
    mi_mcd_count = sum(
        len([tok for tok in str(val).split("; ") if tok.strip()])
        for val in mi_partial["sec203_partial_county_mcds"].dropna().tolist()
    )
    assert mi_mcd_count == 4
    assert direct_mcds + mi_mcd_count == 86


def test_connector_openfema_ct_dr4820_and_tribal_separation(real_data_dir: Path) -> None:
    """Canonical `openfema_disasters.parquet` matches DR-4820-CT and separates tribal 000 rows."""
    fema_path = real_data_dir / "external" / "openfema_disasters.parquet"
    if not fema_path.is_file():
        pytest.skip(f"Optional canonical source output not present: {fema_path.name}")

    fema_df = pd.read_parquet(fema_path)
    gb = pd.read_parquet(real_data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    gb24 = gb[gb["Year"] == 2024].copy()
    df = join_openfema_to_eavs(fema_df, gb24, year=2024, days_before=95)

    ct_dr = df[(df["State_Abbr"] == "CT") & df["has_pre_election_dr"].fillna(False)]
    assert not ct_dr.empty, "Expected CT towns matched to DR-4820-CT"
    assert set(ct_dr["county_fips_2020"].astype(str)) == {"09001", "09005", "09009"}
    assert ct_dr["disaster_numbers"].astype(str).str.contains("DR-4820-CT").all()

    # Zero genuine statewide DRs in 2024; tribal 000 rows never bleed into county DR indicators.
    assert int(df["has_statewide_declaration"].fillna(False).sum()) == 0
    assert int(df["state_has_tribal_noncounty_declaration"].fillna(False).sum()) > 0
    for tribal_only_state in ("AZ", "MT"):
        sub = df[df["State_Abbr"] == tribal_only_state]
        assert not sub.empty
        assert sub["state_has_tribal_noncounty_declaration"].fillna(False).all()
        assert not sub["has_pre_election_dr"].fillna(False).any(), (
            f"Tribal 000 declaration bled into county has_pre_election_dr for {tribal_only_state}"
        )
        assert sub["disaster_numbers"].isna().all()
    county_dr_strings = df["disaster_numbers"].dropna().astype(str)
    for tribal_dr_id in ("DR-4840-AZ", "DR-4847-MT", "DR-4818-NY"):
        assert not county_dr_strings.str.contains(tribal_dr_id).any(), (
            f"Tribal declaration {tribal_dr_id} leaked into county disaster_numbers"
        )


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


def test_odcs_truthfulness_against_real_data(real_data_dir: Path) -> None:
    """Data-driven ODCS gate across all built contracts: 0 boilerplate, honest units & ranges."""
    from companions import mart
    from companions.odcs import build_odcs_contract, discover_registered_dataset_specs

    specs = discover_registered_dataset_specs()
    by_table = {s.table_name: s for s in specs.values()}

    odcs_dir = real_data_dir / "enriched" / "companions" / "odcs"
    checked: list[tuple[str, pa.Schema, Path | None]] = []
    if odcs_dir.is_dir():
        for fp in sorted(odcs_dir.rglob("*.odcs.json")):
            rel = fp.relative_to(odcs_dir)
            pq_path = real_data_dir / rel.with_name(rel.name.replace(".odcs.json", ".parquet"))
            tbl = pq_path.stem
            if tbl in by_table and pq_path.is_file():
                schema = (
                    mart.MART_8_SCHEMA
                    if tbl == "mart_8_cd_rollups_cvr_forensics"
                    else pq.read_schema(pq_path)
                )
                checked.append((tbl, schema, pq_path))

    # Always cover all 9 marts even when odcs/ directory was not pre-emitted.
    from companions import vcu_mart

    seen_tables = {t for t, _, _ in checked}
    marts_dir = real_data_dir / "enriched" / "companions_local" / "marts"
    for sk, schema in (
        ("mart_1_turnout_residual_votes", mart.MART_1_SCHEMA),
        ("mart_2_mail_rejection_lost_votes", mart.MART_2_SCHEMA),
        ("mart_3_list_maintenance_policy", mart.MART_3_SCHEMA),
        ("mart_4_polling_access_voter_exp", mart.MART_4_SCHEMA),
        ("mart_5_tech_audits_certification", mart.MART_5_SCHEMA),
        ("mart_6_governance_finance_shocks", mart.MART_6_SCHEMA),
        ("mart_7_equity_disability_tribal_litigation", mart.MART_7_SCHEMA),
        ("mart_8_cd_rollups_cvr_forensics", mart.MART_8_SCHEMA),
        ("mart_9_vcu_jurisdictions", vcu_mart.MART_9_SCHEMA),
    ):
        if sk not in seen_tables:
            mpq = marts_dir / f"{sk}.parquet"
            checked.append((sk, schema, mpq if mpq.is_file() else None))

    assert len(checked) >= 9
    for tbl, schema, pq_path in checked:
        contract = build_odcs_contract(schema, by_table[tbl], enforce_concept_types=False)
        df = pd.read_parquet(pq_path) if pq_path is not None and pq_path.is_file() else None
        for prop in contract["schema"][0]["properties"]:
            desc = prop.get("description", "")
            assert " column '" not in desc, f"Boilerplate desc: {tbl}.{prop['name']}: {desc}"
            us = next(
                (
                    cp["value"]
                    for cp in prop.get("customProperties", [])
                    if cp["property"] == "unit_scale"
                ),
                None,
            )
            assert not (prop["logicalType"] == "integer" and us == "proportion [0, 1]"), (
                f"{tbl}.{prop['name']} is integer with proportion [0, 1]"
            )
            if df is not None and prop["name"] in df.columns:
                if us == "proportion [0, 1]":
                    vals = pd.to_numeric(df[prop["name"]], errors="coerce").dropna()
                    if not vals.empty:
                        assert float(vals.min()) >= -1e-9 and float(vals.max()) <= 1.0 + 1e-9, (
                            f"{tbl}.{prop['name']} out of [0, 1]: [{vals.min()}, {vals.max()}]"
                        )
                elif us == "count":
                    vals = pd.to_numeric(df[prop["name"]], errors="coerce").dropna()
                    if not vals.empty:
                        assert float(vals.min()) >= 0.0, (
                            f"{tbl}.{prop['name']} negative count min={vals.min()}"
                        )


def test_errata_paths_and_real_mart_truthfulness(real_data_dir: Path) -> None:
    """Every Python path cited in upstream_errata.csv exists; real marts mask known defects."""
    from companions.mart import _ERRATA_FIPS10_RE, _load_errata_index

    repo_root = Path(__file__).resolve().parents[1]
    errata_df = load_upstream_errata()
    for row in errata_df.itertuples(index=False):
        if str(row.scope).lower() == "jurisdiction":
            assert _ERRATA_FIPS10_RE.findall(str(row.evidence_summary)), (
                f"scope=jurisdiction row missing YYYY|ST|FIPS10 token: {row.erratum_id}"
            )
        for text in (str(row.pipeline_handling), str(row.source_reference)):
            for match in re.findall(r"[a-zA-Z0-9_./-]+\.py", text):
                assert (repo_root / match).is_file(), (
                    f"Missing .py cited by {row.erratum_id}: {match}"
                )

    err_idx = _load_errata_index()
    assert {
        (2006, "KY", "21013"),
        (2006, "WA", "53077"),
        (2008, "TX", "48229"),
        (2014, "TX", "48303"),
        (2020, "AL", "01095"),
        (2020, "IL", "17053"),
        (2020, "IL", "17093"),
        (2020, "IL", "17163"),
        (2020, "IL", "17169"),
        (2020, "IL", "17175"),
        (2022, "IL", "17145"),
        (2024, "IL", "17081"),
    } <= err_idx.mart3_mask_counties
    assert {(2024, "CT", "09110"), (2024, "CT", "09120")} <= err_idx.mart3_sentinel_mask_counties
    assert {
        (2024, "CT", "0900387000"),
        (2024, "CT", "0900174190"),
    } <= err_idx.mart3_mask_juris_fips10
    assert (2020, "KS", "20091") in err_idx.mail_swap_counties
    assert (2022, "UT", "49053") in err_idx.mail_swap_counties

    marts_dir = real_data_dir / "enriched" / "companions_local" / "marts"
    if not (marts_dir / "mart_2_mail_rejection_lost_votes.parquet").is_file():
        tier_a_marts = real_data_dir / "enriched" / "companions" / "marts"
        if (tier_a_marts / "mart_2_mail_rejection_lost_votes.parquet").is_file():
            marts_dir = tier_a_marts
        else:
            pytest.skip("Built real marts not present in data_dir")

    m2 = pd.read_parquet(marts_dir / "mart_2_mail_rejection_lost_votes.parquet")
    wi08 = m2[(m2["Year"] == 2008) & (m2["State_Abbr"] == "WI")]
    assert not wi08.empty
    assert wi08["has_upstream_errata_flag"].all()
    assert wi08["estimated_unreturned_plus_rejected_mail"].isna().all()
    assert wi08["eavs_mail_return_rate"].isna().all()
    assert wi08["eavs_unreturned_mail_rate"].isna().all()
    sa_cols = [
        "state_admin_mail_sent",
        "state_admin_mail_returned",
        "state_admin_mail_accepted",
        "state_admin_mail_rejected",
        "state_admin_mail_cured",
        "state_admin_mail_rejection_rate",
    ]
    empty_sa = m2["state_admin_mail_source"].notna() & m2[sa_cols].isna().all(axis=1)
    assert int(empty_sa.sum()) == 0
    nc24_sa = m2[
        (m2["Year"] == 2024)
        & (m2["State_Abbr"] == "NC")
        & (m2["state_admin_mail_source"] == "nc_absentee")
    ]
    if not nc24_sa.empty:
        assert float(nc24_sa["state_admin_mail_returned"].sum()) < 400_000.0
        assert (
            nc24_sa["state_admin_mail_accepted"] + nc24_sa["state_admin_mail_rejected"]
            == nc24_sa["state_admin_mail_returned"]
        ).all()
    nj24_sa = m2[
        (m2["Year"] == 2024)
        & (m2["State_Abbr"] == "NJ")
        & (m2["state_admin_mail_source"] == "nj_periodic_pdf")
    ]
    if not nj24_sa.empty:
        assert nj24_sa["state_admin_mail_rejected"].isna().all()
    oh24 = m2[(m2["Year"] == 2024) & (m2["State_Abbr"] == "OH")]
    if not oh24.empty:
        assert not oh24["has_state_admin_mail_detail"].fillna(False).any()

    m3 = pd.read_parquet(marts_dir / "mart_3_list_maintenance_policy.parquet")
    il20 = m3[(m3["Year"] == 2020) & (m3["county_fips_2022"].isin(["17163", "17175"]))]
    for col in (
        "voter_churn_rate",
        "sentinel_expected_churn_rate",
        "sentinel_eb_posterior_churn_rate",
        "sentinel_churn_anomaly_z",
        "sentinel_nmf_residual",
        "sentinel_churn_anomaly_flag",
    ):
        assert il20[col].isna().all(), f"IL 2020 swap {col} leaked"
    il24_j = m3[(m3["Year"] == 2024) & (m3["county_fips_2022"] == "17081")]
    assert il24_j["purge_vs_expected_churn_ratio"].isna().all()
    assert (
        m3["eavs_a12e_nonvoting_removal_rate"].notna()
        & m3["eavs_purge_rate_tot"].notna()
        & (m3["eavs_a12e_nonvoting_removal_rate"] > m3["eavs_purge_rate_tot"] + 1e-9)
    ).sum() == 0
    assert (
        m3["sentinel_churn_anomaly_z"].isna() & m3["sentinel_churn_anomaly_flag"].notna()
    ).sum() == 0

    m4 = pd.read_parquet(marts_dir / "mart_4_polling_access_voter_exp.parquet")
    ri20 = m4[(m4["Year"] == 2020) & (m4["county_fips_2022"].isin(["44003", "44005", "44009"]))]
    assert ri20["eavs_voters_per_pollworker"].isna().all()
    oh08_k = m4[(m4["Year"] == 2008) & (m4["county_fips_2022"] == "39083")]
    assert oh08_k["eavs_voters_per_pollworker"].isna().all()
    ca20_pl = m4[(m4["Year"] == 2020) & (m4["county_fips_2022"] == "06063")]
    assert ca20_pl["eavs_voters_per_pollworker"].isna().all()
    corrupt_shocks = m4[
        (m4["Year"] == 2024) & (m4["county_fips_2022"].isin(["01095", "17053", "17093", "17169"]))
    ]
    assert corrupt_shocks["site_load_spike_pct"].isna().all()

    m6 = pd.read_parquet(marts_dir / "mart_6_governance_finance_shocks.parquet")
    tx24_sal = m6[(m6["Year"] == 2024) & (m6["State_Abbr"] == "TX")][
        "bpc_state_mean_salary"
    ].dropna()
    if not tx24_sal.empty:
        assert (tx24_sal <= 500_000.0).all()
    ny20_sal = m6[(m6["Year"] == 2020) & (m6["State_Abbr"] == "NY")]["bpc_state_mean_salary"]
    assert ny20_sal.isna().all()
    ca16_sm = m6[(m6["Year"] == 2016) & (m6["county_fips_2022"] == "06081")]
    if not ca16_sm.empty and ca16_sm["finance_harmonized_source"].eq("mohr_mit_opcap").any():
        assert float(ca16_sm["election_spend_capital_usd"].iloc[0]) == pytest.approx(-3836.0)
    if marts_dir.parent.name == "companions_local":
        assert int((m6["ferrer_clerk_turnover"] == 1.0).sum()) >= 100

    m7 = pd.read_parquet(marts_dir / "mart_7_equity_disability_tribal_litigation.parquet")
    wa_m7 = m7[m7["State_Abbr"] == "WA"]
    assert wa_m7["ecological_fallacy_guard_flag"].all()
    nc24_m7 = m7[(m7["Year"] == 2024) & (m7["State_Abbr"] == "NC")]
    assert not (nc24_m7["svra_hispanic_share"] == 0.0).any()

    m8_path = marts_dir / "mart_8_cd_rollups_cvr_forensics.parquet"
    if m8_path.is_file():
        m8 = pd.read_parquet(m8_path)
        nv3204 = m8[(m8["Year"] == 2026) & (m8["cd_geoid"] == "3204")]
        if not nv3204.empty:
            assert nv3204["cvr_undervotes"].isna().all()
            assert nv3204["cvr_overvotes"].isna().all()
        assert (m8["has_cvr_forensics"] == m8["cvr_contest_scope"].notna()).all()
        if "cd_denom_weighted_est" in m8.columns and "cd_metric_weighted_est" in m8.columns:
            assert (
                int(
                    (
                        (m8["cd_denom_weighted_est"] < 10.0) & m8["cd_metric_weighted_est"].notna()
                    ).sum()
                )
                == 0
            )

    # Wave 8 real-data invariants:
    # - mart_4: 0 rows with eavs_voters_per_pollworker < 1.0 (2012 TX & <2% in-person masked)
    assert int((m4["eavs_voters_per_pollworker"] < 1.0).sum()) == 0
    tx12_m4 = m4[(m4["Year"] == 2012) & (m4["State_Abbr"] == "TX")]
    if not tx12_m4.empty:
        assert tx12_m4["eavs_voters_per_pollworker"].isna().all()

    # - mart_3: zero sign flips between purge_vs_expected_churn_ratio > 1.0 and excess > 0.0
    m3_both = (
        m3["purge_vs_expected_churn_ratio"].notna() & m3["excess_removals_above_churn"].notna()
    )
    ratio_s = m3["purge_vs_expected_churn_ratio"]
    excess_s = m3["excess_removals_above_churn"]
    sign_flips = m3_both & (
        ((ratio_s > 1.0 + 1e-9) & (excess_s <= 0.0)) | ((ratio_s < 1.0 - 1e-9) & (excess_s >= 0.0))
    )
    assert int(sign_flips.sum()) == 0

    # - mart_1: 2014 AL turnout erratum masked & has_upstream_errata_flag = True
    m1_path = marts_dir / "mart_1_turnout_residual_votes.parquet"
    if m1_path.is_file():
        m1 = pd.read_parquet(m1_path)
        al14 = m1[(m1["Year"] == 2014) & (m1["State_Abbr"] == "AL")]
        if not al14.empty:
            assert al14["has_upstream_errata_flag"].all()
            assert al14["eavs_turnout_rate_registered"].isna().all()
            assert al14["eavs_vs_uf_ballots_ratio"].isna().all()

    # - mart_2: 2022 OR retain >= 34 valid mail_rejection_rate counties
    or22 = m2[(m2["Year"] == 2022) & (m2["State_Abbr"] == "OR")]
    if not or22.empty:
        assert int(or22["eavs_mail_rejection_rate"].notna().sum()) >= 34

    # - mart_7: state_vra_* & state_courtlistener_* prefixes enforced
    assert "state_vra_case_count" in m7.columns
    assert "state_courtlistener_opinion_count" in m7.columns
    assert "vra_case_count" not in m7.columns
    assert "courtlistener_opinion_count" not in m7.columns

    # - dim_cd_120: 441 statutory rows, zero ZZ
    dim_cd120_path = real_data_dir / "enriched" / "companions" / "dimensions" / "dim_cd_120.parquet"
    if dim_cd120_path.is_file():
        cd120 = pd.read_parquet(dim_cd120_path)
        assert len(cd120) == 441
        assert not cd120["cd_code"].eq("ZZ").any()
