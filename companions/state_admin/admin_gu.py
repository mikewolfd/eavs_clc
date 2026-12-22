"""Tier A zero-key connector for Guam Election Commission (GEC) direct Google Drive CSVs.

Provides the shared ES&S Electionware 2-row wide CSV parser (:func:`parse_ess_two_row_wide_csv`)
used by both Guam (2024G / 2026G direct Google Drive exports) and Rhode Island
(``Gen26_EXPORT.CSV``).

Key guardrails:
- Territory-wide EAVS identity: ``State_Abbr="GU"``, ``FIPSCode="6601000000"``,
  ``county_fips_2022="66010"``.
- Explicit schema-drift resilience between Guam 2024G (6 leading columns including
  ``PRECINCT CODE`` + Chamorro UTF-8 diacritics) and Guam 2026G (5 leading columns dropping
  ``PRECINCT CODE`` and leaving ``COUNTY NUMBER`` blank).
- Dynamically separates leading turnout/precinct metadata columns (blank in header row 1) from
  contest/choice columns (contest title in row 0, choice/candidate/OVER VOTES/UNDER VOTES in row 1).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    scrub_free_text_pii,
)
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "state_admin_gu"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_gu"

STATE_ABBR: str = "GU"
GU_FIPS_CODE_10: str = "6601000000"
GU_COUNTY_FIPS: str = "66010"

GU_2026G_CSV_URL: str = (
    "https://drive.google.com/uc?export=download&id=1yhawYqOqiEooYNxBv1G2tnSD27MF5QRR"
)
GU_DEFAULT_URLS: dict[int, str] = {
    2026: GU_2026G_CSV_URL,
}

_ESS_LEADING_META_ALIASES: dict[str, str] = {
    "COUNTY NUMBER": "county_number",
    "COUNTY": "county_number",
    "PRECINCT CODE": "precinct_code",
    "PRECINCT NUMBER": "precinct_code",
    "PRECINCT NAME": "precinct_name",
    "PRECINCT": "precinct_name",
    "REGISTERED VOTERS TOTAL": "registered_voters_total",
    "REGISTERED VOTERS - TOTAL": "registered_voters_total",
    "BALLOTS CAST TOTAL": "ballots_cast_total",
    "BALLOTS CAST - TOTAL": "ballots_cast_total",
    "BALLOTS CAST BLANK": "ballots_cast_blank",
    "BALLOTS CAST - BLANK": "ballots_cast_blank",
}

ESS_TURNOUT_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("FIPSCode", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_number", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("registered_voters_total", pa.int64()),
        ("ballots_cast_total", pa.int64()),
        ("ballots_cast_blank", pa.int64()),
    ]
)

ESS_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("FIPSCode", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_number", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_name", pa.string()),
        ("choice_name", pa.string()),
        ("votes", pa.int64()),
        ("is_overvote", pa.bool_()),
        ("is_undervote", pa.bool_()),
        ("is_write_in", pa.bool_()),
    ]
)

_GU_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Guam territory-wide county-equivalent FIPS 66010 (FIPSCode 6601000000).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "gu_precinct_turnout": build_state_admin_spec(
        dataset_id="state_admin_gu_precinct_turnout",
        table_name="gu_precinct_turnout",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "precinct_name"),
        relationships=_GU_BRIDGE_REL,
        caveats=(
            "Guam 2024G includes PRECINCT CODE (6 leading cols); 2026G omits PRECINCT CODE "
            "(5 leading cols) and leaves COUNTY NUMBER blank.",
            "Territory-wide EAVS key FIPSCode='6601000000' and county_fips_2022='66010'.",
        ),
        description="Guam Election Commission precinct-level registration and ballots cast.",
    ),
    "gu_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_gu_precinct_results",
        table_name="gu_precinct_results",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "precinct_name", "contest_name", "choice_name"),
        relationships=_GU_BRIDGE_REL,
        caveats=(
            "Normalized from ES&S Electionware 2-row wide CSV preserving Chamorro UTF-8 "
            "diacritics, OVER VOTES, UNDER VOTES, and Write-in rows.",
        ),
        description="Guam Election Commission precinct-by-contest vote totals.",
    ),
}


@dataclass(frozen=True)
class GuAdminBuildResult:
    """Outputs and diagnostics from :func:`run_admin_gu`."""

    paths: CompanionPaths
    turnout_parquet: Path
    results_parquet: Path
    turnout_receipt: Path
    results_receipt: Path
    turnout_rows: int
    results_rows: int


def _parse_opt_int(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    try:
        return int(cleaned)
    except ValueError:
        val = float(cleaned)
        if val.is_integer():
            return int(val)
        raise ValueError(f"Non-integer vote/count value in ES&S CSV: {raw!r}.")


def parse_ess_two_row_wide_csv(
    csv_path: Path,
    *,
    election_year: int,
    state_abbr: str,
    default_fips_10: str | None = None,
    default_county_fips: str | None = None,
    drop_zero_choice_rows: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse an ES&S Electionware 2-row wide CSV into normalized ``(turnout_df, results_df)``.

    Row 0 holds leading precinct/turnout headers followed by repeated contest names.
    Row 1 holds blanks under leading metadata columns followed by choice/candidate labels
    (including ``OVER VOTES``, ``UNDER VOTES``, and ``Write-in``). Handles 5- or 6-column
    leading metadata blocks (e.g., Guam 2024G with ``PRECINCT CODE`` vs. 2026G without it) and
    wide >16 KB headers (e.g., Rhode Island ``Gen26_EXPORT.CSV``).
    """
    path = Path(csv_path)
    enc = detect_text_encoding(path)

    turnout_rows: list[dict[str, Any]] = []
    result_rows: list[dict[str, Any]] = []

    with path.open("r", encoding=enc, newline="") as fh:
        reader = csv.reader(fh)
        row0 = next(reader, None)
        row1 = next(reader, None)
        if row0 is None or row1 is None:
            return (
                apply_arrow_schema(pd.DataFrame(), ESS_TURNOUT_SCHEMA),
                apply_arrow_schema(pd.DataFrame(), ESS_RESULTS_SCHEMA),
            )

        max_cols = max(len(row0), len(row1))
        h0 = [c.strip() for c in row0] + [""] * (max_cols - len(row0))
        h1 = [c.strip() for c in row1] + [""] * (max_cols - len(row1))

        # Classify leading metadata columns (blank row-1 OR canonical leading header) vs contests.
        meta_idx: dict[str, int] = {}
        contest_cols: list[tuple[int, str, str]] = []
        last_contest = ""
        in_contests = False

        for idx in range(max_cols):
            c0 = h0[idx]
            c1 = h1[idx]
            c0_up = " ".join(c0.upper().split())
            if not in_contests and c1 == "" and c0_up in _ESS_LEADING_META_ALIASES:
                meta_idx[_ESS_LEADING_META_ALIASES[c0_up]] = idx
                continue
            if not in_contests and c1 == "" and c0 == "":
                continue
            in_contests = True
            contest = c0 or last_contest
            if contest:
                last_contest = contest
            choice = c1 or c0
            if contest and choice:
                contest_cols.append((idx, contest, choice))

        if "precinct_name" not in meta_idx:
            raise ValueError(
                f"ES&S 2-row wide CSV {path} missing PRECINCT NAME leading column; "
                f"row0[:8]={h0[:8]!r}."
            )

        def _cell(row: list[str], key: str) -> str | None:
            col_i = meta_idx.get(key)
            if col_i is None or col_i >= len(row):
                return None
            return clean_opt_str_scalar(row[col_i])

        for row in reader:
            if not any(cell.strip() for cell in row):
                continue
            precinct_name = _cell(row, "precinct_name")
            if precinct_name is None:
                continue
            county_num = _cell(row, "county_number")
            precinct_code = _cell(row, "precinct_code")
            reg_total = _parse_opt_int(_cell(row, "registered_voters_total"))
            cast_total = _parse_opt_int(_cell(row, "ballots_cast_total"))
            cast_blank = _parse_opt_int(_cell(row, "ballots_cast_blank"))

            turnout_rows.append(
                {
                    "election_year": int(election_year),
                    "State_Abbr": state_abbr,
                    "FIPSCode": default_fips_10,
                    "county_fips_2022": default_county_fips,
                    "county_number": county_num,
                    "precinct_code": precinct_code,
                    "precinct_name": precinct_name,
                    "registered_voters_total": reg_total,
                    "ballots_cast_total": cast_total,
                    "ballots_cast_blank": cast_blank,
                }
            )

            for c_idx, contest, choice in contest_cols:
                raw_v = row[c_idx] if c_idx < len(row) else ""
                votes = _parse_opt_int(raw_v)
                if votes is None:
                    continue
                if drop_zero_choice_rows and votes == 0:
                    continue
                ch_up = choice.upper()
                result_rows.append(
                    {
                        "election_year": int(election_year),
                        "State_Abbr": state_abbr,
                        "FIPSCode": default_fips_10,
                        "county_fips_2022": default_county_fips,
                        "county_number": county_num,
                        "precinct_code": precinct_code,
                        "precinct_name": precinct_name,
                        "contest_name": contest,
                        "choice_name": choice,
                        "votes": votes,
                        "is_overvote": "OVER VOTE" in ch_up or ch_up == "OVERVOTES",
                        "is_undervote": "UNDER VOTE" in ch_up or ch_up == "UNDERVOTES",
                        "is_write_in": "WRITE-IN" in ch_up or "WRITE IN" in ch_up,
                    }
                )

    turnout_df = pd.DataFrame(turnout_rows)
    results_df = pd.DataFrame(result_rows)
    if not turnout_df.empty:
        turnout_df["precinct_name"] = scrub_free_text_pii(turnout_df["precinct_name"])
    if not results_df.empty:
        results_df["precinct_name"] = scrub_free_text_pii(results_df["precinct_name"])
    return (
        apply_arrow_schema(turnout_df, ESS_TURNOUT_SCHEMA),
        apply_arrow_schema(results_df, ESS_RESULTS_SCHEMA),
    )


def parse_gu_ess_csv(
    csv_path: Path, *, election_year: int = 2026
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse one Guam Election Commission ES&S 2-row wide CSV with canonical GU territory keys."""
    return parse_ess_two_row_wide_csv(
        csv_path,
        election_year=election_year,
        state_abbr=STATE_ABBR,
        default_fips_10=GU_FIPS_CODE_10,
        default_county_fips=GU_COUNTY_FIPS,
    )


def run_admin_gu(
    *,
    data_dir: Path | None = None,
    year_urls: Mapping[int, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> GuAdminBuildResult:
    """Fetch (or read cached) Guam Google Drive ES&S CSVs and write Parquet tables + receipts."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    turnout_pq = paths.external_dir / "gu_precinct_turnout.parquet"
    results_pq = paths.external_dir / "gu_precinct_results.parquet"
    targets = dict(GU_DEFAULT_URLS if year_urls is None else year_urls)

    if offline:
        missing_raw = [
            yr for yr in sorted(targets) if not (paths.raw_dir / f"gu_{yr}g_results.csv").is_file()
        ]
        if missing_raw and turnout_pq.is_file() and results_pq.is_file():
            t_rec = verify_parquet_receipt(turnout_pq)
            r_rec = verify_parquet_receipt(results_pq)
            return GuAdminBuildResult(
                paths=paths,
                turnout_parquet=turnout_pq,
                results_parquet=results_pq,
                turnout_receipt=receipt_path_for(turnout_pq),
                results_receipt=receipt_path_for(results_pq),
                turnout_rows=int(t_rec["row_count"]),
                results_rows=int(r_rec["row_count"]),
            )

    turnout_parts: list[pd.DataFrame] = []
    result_parts: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    urls_used: list[str] = []

    for yr in sorted(targets):
        url = targets[yr]
        dest = paths.raw_dir / f"gu_{yr}g_results.csv"
        raw_path, raw_sha = fetch_with_content_guard(
            url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"Guam {yr}G ES&S CSV",
        )
        t_df, r_df = parse_gu_ess_csv(raw_path, election_year=yr)
        turnout_parts.append(t_df)
        result_parts.append(r_df)
        raw_shas[raw_path.name] = raw_sha
        urls_used.append(url)

    turnout_all = (
        apply_arrow_schema(pd.concat(turnout_parts, ignore_index=True), ESS_TURNOUT_SCHEMA)
        if turnout_parts
        else apply_arrow_schema(pd.DataFrame(), ESS_TURNOUT_SCHEMA)
    )
    results_all = (
        apply_arrow_schema(pd.concat(result_parts, ignore_index=True), ESS_RESULTS_SCHEMA)
        if result_parts
        else apply_arrow_schema(pd.DataFrame(), ESS_RESULTS_SCHEMA)
    )

    t_pq, t_rec = write_parquet_with_receipt(
        turnout_all,
        turnout_pq,
        source_urls=urls_used,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={"connector": CONNECTOR_NAME, "table": "gu_precinct_turnout"},
    )
    r_pq, r_rec = write_parquet_with_receipt(
        results_all,
        results_pq,
        source_urls=urls_used,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={"connector": CONNECTOR_NAME, "table": "gu_precinct_results"},
    )
    verify_parquet_receipt(t_pq)
    verify_parquet_receipt(r_pq)
    logger.success(
        f"Guam admin build complete: turnout={len(turnout_all)} rows, "
        f"results={len(results_all)} rows"
    )
    return GuAdminBuildResult(
        paths=paths,
        turnout_parquet=t_pq,
        results_parquet=r_pq,
        turnout_receipt=t_rec,
        results_receipt=r_rec,
        turnout_rows=len(turnout_all),
        results_rows=len(results_all),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Guam GEC ES&S election Parquet tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_admin_gu(data_dir=args.data_dir, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "ESS_RESULTS_SCHEMA",
    "ESS_TURNOUT_SCHEMA",
    "GU_2026G_CSV_URL",
    "GU_COUNTY_FIPS",
    "GU_DEFAULT_URLS",
    "GU_FIPS_CODE_10",
    "GuAdminBuildResult",
    "STATE_ABBR",
    "parse_ess_two_row_wide_csv",
    "parse_gu_ess_csv",
    "run_admin_gu",
]

if __name__ == "__main__":
    main()
