"""Pure 8-dep Tier C loader and ODCS specs for Purcell & Election Litigation feeds.

Consumes receipt-backed ZSTD Parquet tables produced by the isolated offline builder
``scripts/dreams/law_in_force/`` unifying:

1. ``purcell_litigation_cases.parquet``: four live zero-auth judicial feeds harmonized to a
   single schema:
   - Democracy Docket WP-JSON (~1,250 voting/election cases, 2019-2026, with Purcell mentions
     and linked court-order PDF URLs).
   - Stanford/MIT Healthy Elections 2020 COVID Case Tracker (628 structured 2020 cases).
   - Supreme Court Database (SCDB 2026_01) voting/VRA/ballot-access/reapportionment decisions
     plus landmark election rulings (including Purcell v. Gonzalez, 549 U.S. 1).
   - Federal Judicial Center (FJC) Integrated Database civil filings filtered strictly to
     Nature of Suit ``NOS == 441`` (Civil Rights: Voting).
2. ``scotus_shadow_docket_elections.parquet``: SCOTUS Shadow Docket Database v2.0
   (``doi:10.7910/DVN/89VEX8``, CC0-1.0) streamed and filtered to election, voting, ballot,
   redistricting, and Purcell emergency-application orders.
3. ``scotus_shadow_docket_annual_summary.parquet``: compact annual-totals denominator rollup
   across all rows of the SCOTUS Shadow Docket v2.0 database.
4. ``courtlistener_purcell_citations.parquet``: CourtListener citation network edges citing
   Purcell v. Gonzalez (549 U.S. 1) and landmark voting-rights Supreme Court decisions,
   enriched with citing court geography, date filed, citation depth, and parentheticals.

Strictly compliant with the 8-dependency AST runtime allowlist (no ``eyecite``, ``citeurl``,
``bs4``, or ``duckdb`` imports).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
import shutil
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, federal_general_election_day

CONNECTOR_NAME: str = "litigation_purcell_shadow_docket"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "litigation/purcell_shadow_docket"

CASES_PARQUET_NAME: str = "purcell_litigation_cases.parquet"
SHADOW_ELECTIONS_PARQUET_NAME: str = "scotus_shadow_docket_elections.parquet"
SHADOW_SUMMARY_PARQUET_NAME: str = "scotus_shadow_docket_annual_summary.parquet"
CL_CITATIONS_PARQUET_NAME: str = "courtlistener_purcell_citations.parquet"

TABLE_FILENAMES: dict[str, str] = {
    "purcell_litigation_cases": CASES_PARQUET_NAME,
    "scotus_shadow_docket_elections": SHADOW_ELECTIONS_PARQUET_NAME,
    "scotus_shadow_docket_annual_summary": SHADOW_SUMMARY_PARQUET_NAME,
    "courtlistener_purcell_citations": CL_CITATIONS_PARQUET_NAME,
}

REQUIRED_TABLES: tuple[str, ...] = tuple(TABLE_FILENAMES.keys())

PURCELL_CASES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("case_uid", pa.string()),
    ("source_feed", pa.string()),
    ("source_case_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("federal_circuit", pa.string()),
    ("court_name", pa.string()),
    ("court_level", pa.string()),
    ("case_name", pa.string()),
    ("case_parties", pa.string()),
    ("docket_number", pa.string()),
    ("Year", pa.int64()),
    ("date_filed", pa.string()),
    ("date_decided", pa.string()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("status", pa.string()),
    ("topics", pa.string()),
    ("purcell_mentioned_flag", pa.bool_()),
    ("emergency_relief_flag", pa.bool_()),
    ("is_voting_rights_case", pa.bool_()),
    ("court_order_urls", pa.string()),
    ("citation_primary", pa.string()),
    ("source_url", pa.string()),
    ("summary_excerpt", pa.string()),
    ("data_license", pa.string()),
)

SHADOW_ELECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("shadow_record_uid", pa.string()),
    ("docket_number", pa.string()),
    ("term", pa.int64()),
    ("date", pa.string()),
    ("Year", pa.int64()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("emergency_application", pa.bool_()),
    ("relief_granted", pa.bool_()),
    ("relief", pa.string()),
    ("action_class", pa.string()),
    ("dissent", pa.bool_()),
    ("disagreement", pa.bool_()),
    ("lower_ct", pa.string()),
    ("State_Abbr", pa.string()),
    ("federal_circuit", pa.string()),
    ("petitioner", pa.string()),
    ("respondent", pa.string()),
    ("gov_petitioner", pa.bool_()),
    ("gov_respondent", pa.bool_()),
    ("is_election_case", pa.bool_()),
    ("is_purcell_related", pa.bool_()),
    ("election_match_reason", pa.string()),
    ("action_text_excerpt", pa.string()),
    ("data_license", pa.string()),
)

SHADOW_ANNUAL_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("term", pa.int64()),
    ("total_orders", pa.int64()),
    ("emergency_application_count", pa.int64()),
    ("emergency_relief_granted_count", pa.int64()),
    ("election_case_count", pa.int64()),
    ("election_emergency_count", pa.int64()),
    ("election_relief_granted_count", pa.int64()),
    ("purcell_related_count", pa.int64()),
    ("dissent_count", pa.int64()),
    ("data_license", pa.string()),
)

CL_PURCELL_CITATIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("edge_uid", pa.string()),
    ("cited_landmark_name", pa.string()),
    ("cited_landmark_citation", pa.string()),
    ("cited_cluster_id", pa.string()),
    ("cited_opinion_id", pa.string()),
    ("citing_opinion_id", pa.string()),
    ("citing_cluster_id", pa.string()),
    ("citation_depth", pa.int64()),
    ("is_purcell_citation", pa.bool_()),
    ("Year", pa.int64()),
    ("date_filed", pa.string()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("federal_circuit", pa.string()),
    ("court_id", pa.string()),
    ("court_level", pa.string()),
    ("case_name", pa.string()),
    ("precedential_status", pa.string()),
    ("parenthetical_text", pa.string()),
    ("provenance_source", pa.string()),
    ("data_license", pa.string()),
)

TABLE_SCHEMAS: dict[str, tuple[tuple[str, pa.DataType], ...]] = {
    "purcell_litigation_cases": PURCELL_CASES_SCHEMA,
    "scotus_shadow_docket_elections": SHADOW_ELECTIONS_SCHEMA,
    "scotus_shadow_docket_annual_summary": SHADOW_ANNUAL_SUMMARY_SCHEMA,
    "courtlistener_purcell_citations": CL_PURCELL_CITATIONS_SCHEMA,
}

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_state (nulls skipped on SCOTUS, multi-state federal "
        "circuits, or federal nationwide cases)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "purcell_litigation_cases": DatasetSpec(
        dataset_id="litigation_purcell_cases",
        table_name="purcell_litigation_cases",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("case_uid",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Harmonizes four zero-auth judicial feeds (Democracy Docket WP-JSON, Healthy "
            "Elections 2020 Tracker, SCDB 2026_01 voting/VRA/ballot-access/reapportionment + "
            "Purcell landmarks, and FJC IDB NOS=441 Civil Rights: Voting).",
            "State_Abbr is intentionally null on federal nationwide or multi-state appellate "
            "disputes where no single state jurisdiction applies.",
        ),
        description=(
            "Unified election and voting-rights litigation corpus with Purcell-doctrine flags, "
            "emergency-relief indicators, court geography, and linked court-order URLs."
        ),
        physical_name=CASES_PARQUET_NAME,
        tags=("litigation", "purcell", "democracy-docket", "healthy-elections", "scdb", "fjc"),
    ),
    "scotus_shadow_docket_elections": DatasetSpec(
        dataset_id="litigation_scotus_shadow_docket_elections",
        table_name="scotus_shadow_docket_elections",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("shadow_record_uid",),
        relationships=(
            _STATE_DIM_REL,
            RelationshipSpec(
                from_columns=("term",),
                to_dataset="scotus_shadow_docket_annual_summary",
                to_columns=("term",),
                description="Totals for every shadow-docket order in the same Supreme Court term.",
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Filtered subset of the SCOTUS Shadow Docket Database v2.0 (doi:10.7910/DVN/89VEX8, "
            "CC0-1.0) covering election, voting, ballot, redistricting, and Purcell emergency "
            "orders; use scotus_shadow_docket_annual_summary for full-docket denominators.",
        ),
        description=(
            "Supreme Court shadow-docket emergency applications and orders involving voting, "
            "elections, redistricting, and Purcell-doctrine stays."
        ),
        physical_name=SHADOW_ELECTIONS_PARQUET_NAME,
        tags=("litigation", "scotus", "shadow-docket", "purcell", "emergency-orders"),
    ),
    "scotus_shadow_docket_annual_summary": DatasetSpec(
        dataset_id="litigation_scotus_shadow_docket_annual_summary",
        table_name="scotus_shadow_docket_annual_summary",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("term",),
        caveats=(
            "Annual denominator rollup across all rows of SCOTUS Shadow Docket Database v2.0 "
            "by Supreme Court term (1993-2024).",
        ),
        description=(
            "Annual SCOTUS shadow-docket order totals, emergency-application relief counts, "
            "dissent counts, and election-litigation shares by Supreme Court term."
        ),
        physical_name=SHADOW_SUMMARY_PARQUET_NAME,
        tags=("litigation", "scotus", "shadow-docket", "aggregate"),
    ),
    "courtlistener_purcell_citations": DatasetSpec(
        dataset_id="litigation_courtlistener_purcell_citations",
        table_name="courtlistener_purcell_citations",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("edge_uid",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={
            "Year": "calendar-year",
            "cited_cluster_id": "courtlistener-cluster-id",
            "citing_cluster_id": "courtlistener-cluster-id",
        },
        caveats=(
            "CourtListener citation-map edges citing Purcell v. Gonzalez (549 U.S. 1) and "
            "landmark Supreme Court voting-rights precedents, enriched with citing court "
            "geography and parentheticals; State_Abbr is null for SCOTUS and multi-state "
            "federal circuits.",
        ),
        description=(
            "Judicial citation network tracking federal and state court invocations of Purcell "
            "v. Gonzalez and landmark voting-rights Supreme Court rulings."
        ),
        physical_name=CL_CITATIONS_PARQUET_NAME,
        tags=("litigation", "courtlistener", "purcell", "citations", "precedent"),
    ),
}


def _resolve_table_path(
    table_name: str,
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
) -> Path:
    if table_name not in TABLE_FILENAMES:
        raise ValueError(
            f"Unknown litigation table {table_name!r}; expected one of {sorted(TABLE_FILENAMES)}."
        )
    filename = TABLE_FILENAMES[table_name]
    if source_dir is not None:
        return Path(source_dir) / filename
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    return paths.external_dir / filename


def load_purcell_litigation_table(
    table_name: str,
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load one receipt-backed Purcell/Litigation Parquet table with fail-closed verification."""
    pq_path = _resolve_table_path(table_name, source_dir=source_dir, data_dir=data_dir)
    if verify_receipt:
        verify_parquet_receipt(pq_path)
    elif not pq_path.is_file():
        raise FileNotFoundError(f"Missing Purcell litigation Parquet artifact: {pq_path}")

    df = pq.read_table(pq_path).to_pandas(types_mapper=pd.ArrowDtype)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=table_name)
    df = apply_arrow_schema(df, TABLE_SCHEMAS[table_name])
    if "State_Abbr" in df.columns and not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    return df


def load_all_purcell_litigation_tables(
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
    verify_receipt: bool = True,
) -> dict[str, pd.DataFrame]:
    """Load and verify all 4 Purcell & Shadow Docket litigation Parquet tables."""
    return {
        name: load_purcell_litigation_table(
            name,
            source_dir=source_dir,
            data_dir=data_dir,
            verify_receipt=verify_receipt,
        )
        for name in REQUIRED_TABLES
    }


def verify_purcell_litigation_bundle(
    source_dir: Path,
    *,
    tables: Sequence[str] = REQUIRED_TABLES,
) -> dict[str, dict[str, Any]]:
    """Fail-closed verification of all litigation Parquets and `.sha256.json` receipts."""
    receipts: dict[str, dict[str, Any]] = {}
    root = Path(source_dir)
    for name in tables:
        pq_path = _resolve_table_path(name, source_dir=root)
        receipt = verify_parquet_receipt(pq_path)
        df = pq.read_table(pq_path).to_pandas(types_mapper=pd.ArrowDtype)
        assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=name)
        receipts[name] = receipt
    return receipts


def ingest_purcell_litigation_bundle(
    source_dir: Path,
    *,
    data_dir: Path | None = None,
    tables: Sequence[str] = REQUIRED_TABLES,
) -> dict[str, Path]:
    """Verify receipt-backed litigation Parquets in `source_dir` and copy into `data_dir`."""
    root = Path(source_dir)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    paths.external_dir.mkdir(parents=True, exist_ok=True)
    outputs: dict[str, Path] = {}
    for name in tables:
        src_pq = _resolve_table_path(name, source_dir=root)
        receipt = verify_parquet_receipt(src_pq)
        dst_pq = paths.external_dir / TABLE_FILENAMES[name]
        src_rec = receipt_path_for(src_pq)
        dst_rec = receipt_path_for(dst_pq)
        if src_pq.resolve() != dst_pq.resolve():
            shutil.copy2(src_pq, dst_pq)
            shutil.copy2(src_rec, dst_rec)
        verify_parquet_receipt(dst_pq)
        outputs[name] = dst_pq
        logger.info(
            f"Verified litigation artifact {name}: {dst_pq} ({receipt.get('row_count')} rows)."
        )
    return outputs


def write_purcell_litigation_table(
    df: pd.DataFrame,
    table_name: str,
    out_dir: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    """Schema-lock, PII-check, and write one litigation Parquet with sibling `.sha256.json`."""
    if table_name not in TABLE_FILENAMES:
        raise ValueError(f"Unknown litigation table {table_name!r}.")
    out_df = apply_arrow_schema(df.copy(), TABLE_SCHEMAS[table_name])
    if "State_Abbr" in out_df.columns and not out_df.empty:
        out_df["State_Abbr"] = normalize_state_abbr(out_df["State_Abbr"])
    return write_parquet_with_receipt(
        out_df,
        Path(out_dir) / TABLE_FILENAMES[table_name],
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )


def _iso_date_series(frame: pd.DataFrame, cols: Sequence[str]) -> pd.Series:
    """Coalesce the first populated ISO YYYY-MM-DD date string across `cols`."""
    if frame.empty:
        return pd.Series([], dtype="object")
    out = pd.Series([None] * len(frame), index=frame.index, dtype="object")
    for col in cols:
        if col not in frame.columns:
            continue
        vals = frame[col].astype("string").str.strip()
        valid = vals.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
        out = out.where(out.notna(), vals.where(valid, None))
    return out


def summarize_litigation_by_state_cycle(
    cases_df: pd.DataFrame,
    shadow_df: pd.DataFrame | None = None,
    cl_cites_df: pd.DataFrame | None = None,
    *,
    cycle_years: Sequence[int] = (2016, 2018, 2020, 2022, 2024, 2026),
) -> pd.DataFrame:
    """Aggregate per-feed litigation counts into look-ahead-free pre- and post-election windows.

    For each federal general election year ``Y`` with Election Day ``E(Y)``:
    - Pre-election window: ``(E(Y - 2), E(Y)]`` (strictly ``<= E(Y)``, zero post-election
      look-ahead contamination).
    - Post-election 90-day window: ``(E(Y), E(Y) + 90 days]`` (post-election recount, canvas,
      and certification contests separated cleanly from pre-election rules).
    - Emits distinct per-feed counts (``dd``, ``he2020``, ``fjc_nos441``, ``scdb``) so cases
      tracked by multiple feeds are never summed twice.
    """
    rows: list[dict[str, Any]] = []
    valid_states: set[str] = set()
    for frame in (cases_df, shadow_df, cl_cites_df):
        if frame is not None and not frame.empty and "State_Abbr" in frame.columns:
            valid_states.update(str(s) for s in frame["State_Abbr"].dropna().unique().tolist())

    c_work = cases_df.copy() if not cases_df.empty else pd.DataFrame()
    if not c_work.empty:
        c_work["_event_date"] = _iso_date_series(
            c_work, ("date_filed", "effective_date", "date_decided")
        )
        c_work = c_work.loc[c_work["State_Abbr"].notna() & c_work["_event_date"].notna()]

    s_work = shadow_df.copy() if shadow_df is not None and not shadow_df.empty else pd.DataFrame()
    if not s_work.empty:
        s_work["_event_date"] = _iso_date_series(s_work, ("date", "effective_date"))
        s_work = s_work.loc[s_work["State_Abbr"].notna() & s_work["_event_date"].notna()]

    cl_work = (
        cl_cites_df.copy() if cl_cites_df is not None and not cl_cites_df.empty else pd.DataFrame()
    )
    if not cl_work.empty:
        cl_work["_event_date"] = _iso_date_series(cl_work, ("date_filed", "effective_date"))
        cl_work = cl_work.loc[
            cl_work["State_Abbr"].notna()
            & cl_work["_event_date"].notna()
            & cl_work["is_purcell_citation"].fillna(False).astype(bool)
        ]

    for cy in sorted(set(int(y) for y in cycle_years)):
        el_day = federal_general_election_day(cy)
        prev_el_day = federal_general_election_day(cy - 2)
        post_end_day = el_day + timedelta(days=90)
        lo_iso = prev_el_day.isoformat()
        el_iso = el_day.isoformat()
        post_hi_iso = post_end_day.isoformat()

        c_pre = (
            c_work.loc[(c_work["_event_date"] > lo_iso) & (c_work["_event_date"] <= el_iso)]
            if not c_work.empty
            else pd.DataFrame()
        )
        c_post = (
            c_work.loc[(c_work["_event_date"] > el_iso) & (c_work["_event_date"] <= post_hi_iso)]
            if not c_work.empty
            else pd.DataFrame()
        )
        s_pre = (
            s_work.loc[(s_work["_event_date"] > lo_iso) & (s_work["_event_date"] <= el_iso)]
            if not s_work.empty
            else pd.DataFrame()
        )
        s_post = (
            s_work.loc[(s_work["_event_date"] > el_iso) & (s_work["_event_date"] <= post_hi_iso)]
            if not s_work.empty
            else pd.DataFrame()
        )
        cl_pre = (
            cl_work.loc[(cl_work["_event_date"] > lo_iso) & (cl_work["_event_date"] <= el_iso)]
            if not cl_work.empty
            else pd.DataFrame()
        )

        for st in sorted(valid_states):
            cp = c_pre.loc[c_pre["State_Abbr"] == st] if not c_pre.empty else pd.DataFrame()
            cq = c_post.loc[c_post["State_Abbr"] == st] if not c_post.empty else pd.DataFrame()
            sp = s_pre.loc[s_pre["State_Abbr"] == st] if not s_pre.empty else pd.DataFrame()
            sq = s_post.loc[s_post["State_Abbr"] == st] if not s_post.empty else pd.DataFrame()
            clp = cl_pre.loc[cl_pre["State_Abbr"] == st] if not cl_pre.empty else pd.DataFrame()
            if cp.empty and cq.empty and sp.empty and sq.empty and clp.empty:
                continue

            def _feed_count(frame: pd.DataFrame, feed: str) -> int:
                if frame.empty:
                    return 0
                return int((frame["source_feed"] == feed).sum())

            dd_pre = (
                cp.loc[cp["source_feed"] == "democracy_docket"] if not cp.empty else pd.DataFrame()
            )
            # Deduplicate Purcell-mentioned cases across feeds by (date_filed, normalized case stem)
            purcell_pre = 0
            if not cp.empty:
                p_sub = cp.loc[cp["purcell_mentioned_flag"].fillna(False).astype(bool)]
                if not p_sub.empty:
                    dedup_keys = {
                        (
                            str(r.get("_event_date") or ""),
                            str(r.get("case_name") or "").lower().strip()[:40],
                        )
                        for r in p_sub.to_dict(orient="records")
                    }
                    purcell_pre = len(dedup_keys)

            rows.append(
                {
                    "State_Abbr": st,
                    "Year": cy,
                    "pre_election_dd_cases_count": len(dd_pre),
                    "pre_election_dd_emergency_count": (
                        int(dd_pre["emergency_relief_flag"].fillna(False).astype(bool).sum())
                        if not dd_pre.empty
                        else 0
                    ),
                    "pre_election_he2020_cases_count": _feed_count(cp, "healthy_elections_2020"),
                    "pre_election_fjc_nos441_cases_count": _feed_count(cp, "fjc_idb_nos_441"),
                    "pre_election_scdb_cases_count": _feed_count(cp, "scdb_2026_01"),
                    "pre_election_purcell_cases_count": purcell_pre,
                    "pre_election_scotus_shadow_orders_count": int(len(sp)),
                    "pre_election_courtlistener_purcell_cites_count": int(len(clp)),
                    "post_election_90d_dd_cases_count": _feed_count(cq, "democracy_docket"),
                    "post_election_90d_he2020_cases_count": _feed_count(
                        cq, "healthy_elections_2020"
                    ),
                    "post_election_90d_fjc_nos441_cases_count": _feed_count(cq, "fjc_idb_nos_441"),
                    "post_election_90d_scotus_shadow_orders_count": int(len(sq)),
                }
            )

    schema = (
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("pre_election_dd_cases_count", pa.int64()),
        ("pre_election_dd_emergency_count", pa.int64()),
        ("pre_election_he2020_cases_count", pa.int64()),
        ("pre_election_fjc_nos441_cases_count", pa.int64()),
        ("pre_election_scdb_cases_count", pa.int64()),
        ("pre_election_purcell_cases_count", pa.int64()),
        ("pre_election_scotus_shadow_orders_count", pa.int64()),
        ("pre_election_courtlistener_purcell_cites_count", pa.int64()),
        ("post_election_90d_dd_cases_count", pa.int64()),
        ("post_election_90d_he2020_cases_count", pa.int64()),
        ("post_election_90d_fjc_nos441_cases_count", pa.int64()),
        ("post_election_90d_scotus_shadow_orders_count", pa.int64()),
    )
    return apply_arrow_schema(pd.DataFrame(rows), schema)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Verify Purcell & Shadow Docket Tier C Parquet tables."
    )
    parser.add_argument("--source-dir", type=Path, required=True, help="Directory with Parquets.")
    args = parser.parse_args(argv)
    receipts = verify_purcell_litigation_bundle(args.source_dir)
    logger.success(
        f"Verified {len(receipts)} Purcell litigation Parquet receipts in {args.source_dir}."
    )


if __name__ == "__main__":
    main()
