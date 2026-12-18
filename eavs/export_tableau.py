"""Reproducible Tableau exporter reading directly from cleaned timeseries.parquet.

Writes five validated, sorted single-row-group ZSTD Parquet tables (CSV optional via --with-csv;
never editable .xlsx):
- tableau_totals: headline jurisdiction-year totals by Metric.
- tableau_breakdowns: reason/channel breakdowns (no 'Total' rows mixed in).
- tableau_rates: pairwise-matched Numerator/Denominator pairs for
  SUM([Numerator]) / SUM([Denominator]), with dual-coverage State_Coverage_Share /
  Meets_Coverage_Threshold, small-N / anomaly / reconciliation provenance flags, and
  jurisdiction-level Wilson 95% score intervals on binomial subset proportions.
- tableau_channel_rates: pairwise-matched registration-channel rejection rates across all 11
  named EAC channels with 2024-only -66 guards and verified-zero narrow-channel exemption.
- tableau_mail_reasons: pairwise-matched decomposed mail rejection reason shares (18 items)
  grouped into analytical families with cycle -66 guards and prior-cycle VBM share
  (C1b / (F1a + C9a)).

Connect Tableau Desktop/Server to the `.parquet` outputs (not `.csv`) to
preserve leading-zero Arrow string FIPSCode / county_fips values.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger
import pandas as pd
import pyarrow as pa

from eavs.aggregate import (
    MIN_COVERAGE_SHARE,
    combine_rate_sentinels,
    compute_excl_updates_denom,
    compute_new_app_denom,
    compute_provisional_denom_sentinel,
    compute_provisional_denominator,
    compute_provisional_weight,
    reconcile_not_applicable_reg_rej,
)
from eavs.channel_rates import (
    DEFAULT_YEARS,
    MAIL_REASON_SPECS,
    REGISTRATION_CHANNEL_SPECS,
    build_channel_rates_table,
    build_id_frame,
    build_mail_reasons_table,
    compute_pairwise_rate_columns,
    extract_value,
    validate_channel_and_mail_tables,
    validate_rate_table,
)
from eavs.config import CLEANED_DATA_DIR, PROCESSED_DATA_DIR
from eavs.geo_bridge import align_eavs_geo_bridge, load_or_build_geo_bridge
from eavs.io import col_nonneg, write_parquet_atomic, write_text_atomic
from eavs.sentinels import (
    filter_sentinel_ledger_by_years,
    resolve_sentinel_ledger,
    sentinel_series_for_column,
)

DEFAULT_TIMESERIES_PATH = CLEANED_DATA_DIR / "timeseries.parquet"
DEFAULT_OUT_DIR = PROCESSED_DATA_DIR / "tableau"

TOTAL_SPECS: tuple[tuple[str, str], ...] = (
    ("Applicants", "reg_tot"),
    ("Registrations Rejected", "reg_rej"),
    ("Mail Rejected", "mail_rej_tot"),
    ("Provisional Rejected", "prov_rej"),
    ("Purged", "remov_tot"),
)

_REG_CHANNELS: tuple[tuple[str, str | tuple[str, ...]], ...] = (
    *[(label, stem) for label, stem, _ in REGISTRATION_CHANNEL_SPECS],
    ("Other", ("oth1", "oth2", "oth3")),
)


def _channel_source(prefix: str, suf: str | tuple[str, ...]) -> str | tuple[str, ...]:
    if isinstance(suf, str):
        return f"{prefix}_{suf}"
    return tuple(f"{prefix}_{s}" for s in suf)


BREAKDOWN_SPECS: tuple[tuple[str, str, str | tuple[str, ...]], ...] = (
    *[("Applicants", label, _channel_source("regtot", suf)) for label, suf in _REG_CHANNELS],
    *[
        ("Registrations Rejected", label, _channel_source("regrej", suf))
        for label, suf in _REG_CHANNELS
    ],
    *[("Mail Rejected", label, src) for label, src, *_ in MAIL_REASON_SPECS],
    ("Provisional Rejected", "Not Registered", "prov_rej_notreginstate"),
    ("Provisional Rejected", "Wrong Jurisdiction", "prov_rej_wrongjuris"),
    ("Provisional Rejected", "Wrong Precinct", "prov_rej_wrongprecinct"),
    ("Provisional Rejected", "Insuffic ID", "prov_rej_id"),
    ("Provisional Rejected", "Incomplete Ballot/Env", "prov_rej_incomplete"),
    ("Provisional Rejected", "Ballot Missing", "prov_rej_missballot"),
    ("Provisional Rejected", "No Signature", "prov_rej_nosign"),
    ("Provisional Rejected", "No Match Signature", "prov_rej_nomatchsign"),
    ("Provisional Rejected", "Already Voted", "prov_rej_alreadyvoted"),
    (
        "Provisional Rejected",
        "Other",
        ("prov_rej_oth1", "prov_rej_oth2", "prov_rej_oth3", "prov_rej_oth4"),
    ),
    ("Purged", "Moved", "remov_moved"),
    ("Purged", "Deceased", "remov_death"),
    ("Purged", "Felony", "remov_convic"),
    ("Purged", "No Response", "remov_novote"),
    ("Purged", "Mentally Incompetent", "remov_incomp"),
    ("Purged", "Voter Request", "remov_voterreq"),
    ("Purged", "Duplicate", "remov_duplicate"),
    ("Purged", "Other", ("remov_oth1", "remov_oth2", "remov_oth3")),
)

_REQUIRED_RATE_COLS = (
    "regist_tot",
    "reg_tot",
    "reg_rej",
    "mail_ret",
    "mail_rej_tot",
    "prov_rej",
    "remov_tot",
)


def _pairwise_rate_frame(
    sub: pd.DataFrame,
    ids: pd.DataFrame,
    metric: str,
    denom: pd.Series,
    numer: pd.Series,
    coverage_weight: pd.Series,
    min_coverage_share: float,
    *,
    not_covered: pd.Series | None = None,
    zero_denom_kind: str | None = None,
    numer_sentinel: pd.Series | None = None,
    denom_sentinel: pd.Series | None = None,
    binomial: bool = True,
    exclude_numer_gt_denom: bool = False,
    zero_reconciled: pd.Series | None = None,
) -> pd.DataFrame:
    """Emit pairwise-matched Numerator/Denominator, dual-coverage, flags, and Wilson 95% CIs."""
    return ids.assign(
        Metric=metric,
        **compute_pairwise_rate_columns(
            sub,
            denom,
            numer,
            min_coverage_share=min_coverage_share,
            coverage_weight=coverage_weight,
            not_covered=not_covered,
            zero_denom_kind=zero_denom_kind,
            numer_sentinel=numer_sentinel,
            denom_sentinel=denom_sentinel,
            binomial=binomial,
            exclude_numer_gt_denom=exclude_numer_gt_denom,
            zero_reconciled=zero_reconciled,
            include_not_covered_flag=True,
            include_zero_reconciled=True,
        ),
    )


def _validate_tables(tables: dict[str, pd.DataFrame], n_rows: int, n_rate_metrics: int) -> None:
    expected = {
        "totals": n_rows * len(TOTAL_SPECS),
        "breakdowns": n_rows * len(BREAKDOWN_SPECS),
        "rates": n_rows * n_rate_metrics,
    }
    for name, df in tables.items():
        if len(df) != expected[name]:
            raise ValueError(f"{name} row count {len(df)} != expected {expected[name]}")
        if df["Year"].isna().any():
            raise ValueError(f"Null Year row detected in '{name}'")
        for id_col in ("State_Abbr", "State_Full", "Jurisdiction_Name"):
            if df[id_col].isna().any():
                raise ValueError(f"Null {id_col} row detected in '{name}'")
        if (df["FIPSCode"] == "0<NA>").fillna(False).any():
            raise ValueError(f"Literal '0<NA>' FIPSCode detected in '{name}'")
        for num_col in ("Value", "Numerator", "Denominator"):
            if num_col in df.columns and (df[num_col] < 0).fillna(False).any():
                raise ValueError(f"Negative value detected in {name}.{num_col}")
    if "Total" in set(tables["breakdowns"]["Category"].dropna()):
        raise ValueError("'Total' rows must not appear in breakdowns['Category']")
    rates = tables["rates"]
    validate_rate_table(rates, "rates", expected["rates"], ("Metric",))
    eac_purge = rates[rates["Metric"] == "Purged (EAC)"]
    if eac_purge["Rate_CI_Low"].notna().any() or eac_purge["Rate_CI_High"].notna().any():
        raise ValueError("Non-null Wilson CI detected on stock/flow metric 'Purged (EAC)'")
    if (rates["Numerator"].isna() & rates["Is_Zero_Reconciled"].fillna(False)).any():
        raise ValueError("Is_Zero_Reconciled set on null Numerator row in 'rates'")


def build_tableau_tables(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    geo_bridge: pd.DataFrame | None = None,
    years: Sequence[int] = DEFAULT_YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> dict[str, pd.DataFrame]:
    """Build validated totals, breakdowns, rates, channel_rates, and mail_reasons DataFrames."""
    ts_work = ts
    if (
        geo_bridge is not None
        and not geo_bridge.empty
        and "canonical_geo_id" not in ts_work.columns
    ):
        ts_work = align_eavs_geo_bridge(ts_work, geo_bridge, bridge_cols=("canonical_geo_id",))

    sub = ts_work[ts_work["Year"].isin(list(years))].copy().reset_index(drop=True)
    if sub.empty:
        raise ValueError(f"No timeseries rows found for years={list(years)}")
    sub_sentinels = filter_sentinel_ledger_by_years(sentinels, years)

    missing_required = [c for c in _REQUIRED_RATE_COLS if c not in sub.columns]
    if missing_required:
        raise KeyError(f"Missing required rate column(s): {missing_required}")

    breakdown_cols = {
        c for _, _, src in BREAKDOWN_SPECS for c in ((src,) if isinstance(src, str) else src)
    }
    missing_breakdowns = sorted(breakdown_cols - set(sub.columns))
    if missing_breakdowns:
        logger.warning(
            f"Exporting with {len(missing_breakdowns)} absent breakdown column(s): "
            f"{missing_breakdowns[:10]}"
        )

    ids = build_id_frame(sub)

    totals = pd.concat(
        [ids.assign(Metric=m, Value=col_nonneg(sub, col)) for m, col in TOTAL_SPECS],
        ignore_index=True,
    )
    breakdowns = pd.concat(
        [
            ids.assign(Metric=m, Category=cat, Value=extract_value(sub, src))
            for m, cat, src in BREAKDOWN_SPECS
        ],
        ignore_index=True,
    )

    regist_tot, remov_tot = col_nonneg(sub, "regist_tot"), col_nonneg(sub, "remov_tot")
    reg_tot, reg_rej_clean = col_nonneg(sub, "reg_tot"), col_nonneg(sub, "reg_rej")
    mail_ret = col_nonneg(sub, "mail_ret")
    reg_tot_sent = sentinel_series_for_column(sub, "reg_tot", sub["reg_tot"], sub_sentinels)
    reg_rej_sent = sentinel_series_for_column(sub, "reg_rej", sub["reg_rej"], sub_sentinels)
    mail_ret_sent = sentinel_series_for_column(sub, "mail_ret", sub["mail_ret"], sub_sentinels)
    mail_rej_sent = sentinel_series_for_column(
        sub, "mail_rej_tot", sub["mail_rej_tot"], sub_sentinels
    )
    prov_rej_sent = sentinel_series_for_column(sub, "prov_rej", sub["prov_rej"], sub_sentinels)
    reg_rej = reconcile_not_applicable_reg_rej(sub, reg_rej_clean, reg_rej_sent).astype("Float64")
    reg_rej_reconciled = (reg_rej_clean.isna() & reg_rej.notna()).fillna(False)

    # Shared EAC Appendix D provisional denominator & coverage weight with incomplete guard.
    prov_parts = {"prov_countfull", "prov_countpart", "prov_rej", "prov_oth"}
    if prov_parts.issubset(sub.columns):
        prov_denom = compute_provisional_denominator(sub).astype("Float64")
        prov_weight = compute_provisional_weight(sub, prov_denom).astype("Float64")
        prov_denom_sent: pd.Series | None = compute_provisional_denom_sentinel(
            sub, prov_denom, sub_sentinels
        )
    else:
        prov_denom = col_nonneg(sub, "prov_tot")
        prov_weight = prov_denom
        prov_denom_sent = (
            sentinel_series_for_column(sub, "prov_tot", sub["prov_tot"], sub_sentinels)
            if "prov_tot" in sub.columns
            else None
        )

    year_num = pd.to_numeric(sub["Year"], errors="raise")
    clc_purge_denom = (
        (regist_tot + remov_tot)
        .astype("Float64")
        .mask(
            ((regist_tot == 0) & (remov_tot > 0)).fillna(False),
            0.0,
        )
    )

    # (metric, denom, numer, coverage_weight, zero_denom_kind, numer_sent, denom_sent, binomial,
    #  exclude_numer_gt_denom, zero_reconciled, not_cov)
    rate_specs: list[
        tuple[
            str,
            pd.Series,
            pd.Series,
            pd.Series,
            str | None,
            pd.Series | None,
            pd.Series | None,
            bool,
            bool,
            pd.Series | None,
            pd.Series | None,
        ]
    ] = [
        (
            "Applicants",
            reg_tot,
            reg_rej,
            reg_tot,
            "reg",
            reg_rej_sent,
            reg_tot_sent,
            True,
            True,
            reg_rej_reconciled,
            None,
        ),
        (
            "Mail Rejected",
            mail_ret,
            col_nonneg(sub, "mail_rej_tot"),
            mail_ret,
            "mail",
            mail_rej_sent,
            mail_ret_sent,
            True,
            True,
            None,
            None,
        ),
        (
            "Provisional Rejected",
            prov_denom,
            col_nonneg(sub, "prov_rej"),
            prov_weight,
            "prov",
            prov_rej_sent,
            prov_denom_sent,
            True,
            True,
            None,
            None,
        ),
        (
            "Purged (CLC)",
            clc_purge_denom,
            remov_tot,
            regist_tot,
            None,
            None,
            None,
            True,
            False,
            None,
            None,
        ),
        (
            "Purged (EAC)",
            regist_tot,
            remov_tot,
            regist_tot,
            None,
            None,
            None,
            False,
            False,
            None,
            None,
        ),
    ]
    if "reg_valid" in sub.columns:
        reg_valid_sent = sentinel_series_for_column(
            sub, "reg_valid", sub["reg_valid"], sub_sentinels
        )
        rate_specs.append(
            (
                "Applicants (New + Rejected)",
                compute_new_app_denom(sub, reg_rej).astype("Float64"),
                reg_rej,
                reg_tot,
                "reg",
                reg_rej_sent,
                combine_rate_sentinels(reg_valid_sent, reg_tot_sent),
                True,
                True,
                reg_rej_reconciled,
                None,
            )
        )
    if "reg_updt" in sub.columns:
        reg_updt_sent = sentinel_series_for_column(sub, "reg_updt", sub["reg_updt"], sub_sentinels)
        rate_specs.append(
            (
                "Applicants (Excl Updates)",
                compute_excl_updates_denom(sub).astype("Float64"),
                reg_rej,
                reg_tot,
                "reg",
                reg_rej_sent,
                combine_rate_sentinels(reg_updt_sent, reg_tot_sent),
                True,
                True,
                reg_rej_reconciled,
                year_num < 2024,
            )
        )

    rates = pd.concat(
        [
            _pairwise_rate_frame(
                sub,
                ids,
                m,
                den,
                num,
                w,
                min_coverage_share,
                not_covered=nc,
                zero_denom_kind=zd_kind,
                numer_sentinel=n_sent,
                denom_sentinel=d_sent,
                binomial=is_binom,
                exclude_numer_gt_denom=excl_gt,
                zero_reconciled=z_rec,
            )
            for m, den, num, w, zd_kind, n_sent, d_sent, is_binom, excl_gt, z_rec, nc in rate_specs
        ],
        ignore_index=True,
    )
    for df in (totals, breakdowns, rates):
        df["Metric"] = df["Metric"].astype(pd.ArrowDtype(pa.string()))
    breakdowns["Category"] = breakdowns["Category"].astype(pd.ArrowDtype(pa.string()))

    sort_base = ["Metric", "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"]
    core_tables = {
        "totals": totals.sort_values(sort_base, na_position="last", ignore_index=True),
        "breakdowns": breakdowns.sort_values(
            ["Metric", "Category", *sort_base[1:]], na_position="last", ignore_index=True
        ),
        "rates": rates.sort_values(sort_base, na_position="last", ignore_index=True),
    }
    _validate_tables(core_tables, len(sub), len(rate_specs))

    # Pass year-filtered `sub` + `sentinels` to build_channel_rates_table; keep unfiltered
    # `ts_work` (with canonical_geo_id attached when available) for build_mail_reasons_table
    # so Year - 2 prior-cycle VBM shares (e.g., 2018 -> 2020) align across renames/FIPS shifts.
    channel_rates = build_channel_rates_table(
        sub, sentinels=sub_sentinels, years=years, min_coverage_share=min_coverage_share
    )
    mail_reasons = build_mail_reasons_table(
        ts_work, sentinels=sub_sentinels, years=years, min_coverage_share=min_coverage_share
    )
    validate_channel_and_mail_tables(channel_rates, mail_reasons, len(sub))
    return {
        **core_tables,
        "channel_rates": channel_rates,
        "mail_reasons": mail_reasons,
    }


def export_tableau(
    timeseries_path: Path = DEFAULT_TIMESERIES_PATH,
    out_dir: Path = DEFAULT_OUT_DIR,
    *,
    sentinels_path: Path | None = None,
    geo_bridge_path: Path | None = None,
    years: Sequence[int] = DEFAULT_YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    write_csv: bool = False,
) -> dict[str, Path]:
    """Export validated Tableau tables as sorted single-row-group ZSTD Parquet (CSV optional)."""
    ts_path = Path(timeseries_path)
    if not ts_path.exists():
        raise FileNotFoundError(f"Cleaned timeseries parquet not found: {ts_path}")

    sentinels = resolve_sentinel_ledger(ts_path, sentinels_path)

    ts_df = pd.read_parquet(ts_path)
    bridge_df: pd.DataFrame | None = None
    if "canonical_geo_id" not in ts_df.columns:
        bridge_df = load_or_build_geo_bridge(
            ts_df, ts_path=ts_path, geo_bridge_path=geo_bridge_path
        )

    tables = build_tableau_tables(
        ts_df,
        sentinels=sentinels,
        geo_bridge=bridge_df,
        years=years,
        min_coverage_share=min_coverage_share,
    )
    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    written: dict[str, Path] = {}
    for name, df in tables.items():
        pq_path = write_parquet_atomic(
            df, target_dir / f"tableau_{name}.parquet", single_row_group=True
        )
        written[f"{name}_parquet"] = pq_path
        csv_path = target_dir / f"tableau_{name}.csv"
        if write_csv:
            write_text_atomic(df.to_csv(index=False), csv_path)
            written[f"{name}_csv"] = csv_path
            logger.info(f"Wrote {pq_path} and {csv_path} ({len(df):,} rows)")
        else:
            if csv_path.exists():
                csv_path.unlink()
                logger.info(f"Pruned stale legacy CSV: {csv_path}")
            logger.info(f"Wrote {pq_path} ({len(df):,} rows)")
    return written


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build reproducible Tableau export tables.")
    parser.add_argument("--input", type=Path, default=DEFAULT_TIMESERIES_PATH)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument(
        "--sentinels",
        type=Path,
        default=None,
        help="Optional sentinel ledger Parquet (defaults to sibling *_sentinels.parquet).",
    )
    parser.add_argument(
        "--geo-bridge",
        type=Path,
        default=None,
        help="Optional geo bridge Parquet (defaults to sibling eavs_geo_bridge.parquet).",
    )
    parser.add_argument("--years", type=int, nargs="+", default=list(DEFAULT_YEARS))
    parser.add_argument(
        "--with-csv",
        action="store_true",
        help="Also emit legacy CSV files alongside Parquet outputs.",
    )
    args = parser.parse_args(argv)
    export_tableau(
        timeseries_path=args.input,
        out_dir=args.out_dir,
        sentinels_path=args.sentinels,
        geo_bridge_path=args.geo_bridge,
        years=args.years,
        write_csv=args.with_csv,
    )


if __name__ == "__main__":
    main()
