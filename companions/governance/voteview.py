"""Tier A connector for Voteview Congressional DW-NOMINATE member ideology (`HSall_members.csv`).

Fetches ``https://voteview.com/static/data/out/members/HSall_members.csv``
(~6.20 MB, live through the 119th Congress ``2025-2027``) and emits two
receipt-backed Parquet tables:

1. ``voteview_members.parquet`` (``public_official`` grain):
   - Strictly filters ``chamber in ("House", "Senate")`` to EXCLUDE
     ``President`` rows (``state_abbrev == "USA"``).
   - Normalizes ``state_abbrev`` -> 2-letter ``State_Abbr`` (join key is
     ``(State_Abbr, congress)``; ``state_icpsr`` is preserved explicitly as
     ``state_icpsr`` and NEVER treated as Census FIPS!).
   - Prefixes ``bioname`` -> ``legislator_name`` to comply with the
     ``public_official`` entity-grain allowlist.
2. ``voteview_state_delegation.parquet`` (``voter_aggregate`` grain):
   - Zero personal columns; summarizes state x congress delegation ideology
     (``mean_nominate_dim1``, ``sd_nominate_dim1``, ``dem_share``,
     ``rep_share``, ``delegation_size``, chamber & party counts).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, is_exact_int_array

TIER: ConnectorTier = "A"
MEMBER_ENTITY_GRAIN: EntityGrain = "public_official"
DELEGATION_ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "governance/voteview"

VOTEVIEW_MEMBERS_URL: str = "https://voteview.com/static/data/out/members/HSall_members.csv"
ALLOWED_CHAMBERS: frozenset[str] = frozenset({"House", "Senate"})

PARTY_CODE_DEM: int = 100
PARTY_CODE_REP: int = 200

MEMBERS_SCHEMA = pa.schema(
    [
        ("congress", pa.int64()),
        ("congress_start_year", pa.int64()),
        ("congress_end_year", pa.int64()),
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("chamber", pa.string()),
        ("district_code", pa.int64()),
        ("icpsr", pa.string()),
        ("state_icpsr", pa.int64()),
        ("bioguide_id", pa.string()),
        ("legislator_name", pa.string()),
        ("party_code", pa.int64()),
        ("party_group", pa.string()),
        ("occupancy", pa.int64()),
        ("last_means", pa.int64()),
        ("born", pa.int64()),
        ("died", pa.int64()),
        ("nominate_dim1", pa.float64()),
        ("nominate_dim2", pa.float64()),
        ("nominate_log_likelihood", pa.float64()),
        ("nominate_geo_mean_probability", pa.float64()),
        ("nominate_number_of_votes", pa.int64()),
        ("nominate_number_of_errors", pa.int64()),
        ("conditional", pa.string()),
        ("nokken_poole_dim1", pa.float64()),
        ("nokken_poole_dim2", pa.float64()),
    ]
)

STATE_DELEGATION_SCHEMA = pa.schema(
    [
        ("congress", pa.int64()),
        ("congress_start_year", pa.int64()),
        ("congress_end_year", pa.int64()),
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("delegation_size", pa.int64()),
        ("house_member_count", pa.int64()),
        ("senate_member_count", pa.int64()),
        ("nominate_dim1_n", pa.int64()),
        ("mean_nominate_dim1", pa.float64()),
        ("sd_nominate_dim1", pa.float64()),
        ("mean_nominate_dim2", pa.float64()),
        ("dem_count", pa.int64()),
        ("rep_count", pa.int64()),
        ("other_party_count", pa.int64()),
        ("dem_share", pa.float64()),
        ("rep_share", pa.float64()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "voteview_members": DatasetSpec(
        dataset_id="governance_voteview_members",
        table_name="voteview_members",
        tier=TIER,
        origin="third_party",
        entity_grain=MEMBER_ENTITY_GRAIN,
        primary_key=("congress", "chamber", "icpsr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={
            "congress_start_year": "calendar-year",
            "congress_end_year": "calendar-year",
        },
        caveats=(
            "Excludes President rows (state_abbrev='USA'); covers House and Senate members only.",
            "state_icpsr is the ICPSR state code and must NEVER be treated as Census state FIPS.",
            "icpsr is emitted as canonical RefSpec Utf8 (^[1-9][0-9]{0,4}$); 99999 is Voteview's "
            "placeholder code, not a member.",
        ),
        description=(
            "Voteview Congressional DW-NOMINATE member ideology panel (House & Senate, "
            "public_official grain) with canonical Utf8 icpsr and bioguide_id identifiers."
        ),
        physical_name="voteview_members.parquet",
        tags=("governance", "voteview", "dw-nominate", "congress"),
    ),
    "voteview_state_delegation": DatasetSpec(
        dataset_id="governance_voteview_state_delegation",
        table_name="voteview_state_delegation",
        tier=TIER,
        origin="rule",
        entity_grain=DELEGATION_ENTITY_GRAIN,
        primary_key=("congress", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={
            "congress_start_year": "calendar-year",
            "congress_end_year": "calendar-year",
        },
        caveats=(
            "Derived state-by-Congress delegation summary aggregated from voteview_members "
            "(House and Senate only; zero personal columns).",
        ),
        description=(
            "State-by-Congress DW-NOMINATE delegation ideology mean/SD and partisan share summary."
        ),
        physical_name="voteview_state_delegation.parquet",
        tags=("governance", "voteview", "dw-nominate", "delegation"),
    ),
}


@dataclass(frozen=True)
class VoteviewBuildResult:
    """Outputs and provenance receipts produced by `build_voteview`."""

    paths: CompanionPaths
    members_parquet: Path
    members_receipt: Path
    delegation_parquet: Path
    delegation_receipt: Path
    member_count: int
    delegation_row_count: int
    excluded_president_count: int
    max_congress: int | None


def _coerce_nullable_int(series: pd.Series) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        num = num.where(num == np.trunc(num), np.nan)
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def _normalize_icpsr_id(series: pd.Series) -> pd.Series:
    """Normalize ICPSR codes (e.g. '29147.0' -> '29147') to canonical RefSpec Utf8 strings."""
    nums = _coerce_nullable_int(series)
    out: list[str | None] = []
    for val in nums.tolist():
        if val is None or pd.isna(val):
            out.append(None)
            continue
        ival = int(val)
        out.append(str(ival) if ival > 0 else None)
    return pd.Series(out, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def _classify_party_group(party_codes: pd.Series) -> pd.Series:
    groups: list[str | None] = []
    for raw in party_codes.tolist():
        if raw is None or pd.isna(raw):
            groups.append(None)
            continue
        code = int(raw)
        if code == PARTY_CODE_DEM:
            groups.append("D")
        elif code == PARTY_CODE_REP:
            groups.append("R")
        else:
            groups.append("other")
    return pd.Series(groups, index=party_codes.index, dtype=pd.ArrowDtype(pa.string()))


def parse_voteview_members(csv_path: Path) -> tuple[pd.DataFrame, int]:
    """Parse `HSall_members.csv`, excluding `President`/`USA` and prefixing `legislator_name`."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]

    required = {"congress", "chamber", "state_abbrev", "party_code", "bioname", "nominate_dim1"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Voteview CSV {csv_path} missing required column(s): {missing}.")

    chamber_clean = clean_opt_str(raw["chamber"])
    keep_mask = chamber_clean.isin(ALLOWED_CHAMBERS).fillna(False)
    excluded_count = int((~keep_mask).sum())

    filtered = raw.loc[keep_mask].copy().reset_index(drop=True)
    if filtered.empty:
        return apply_arrow_schema(pd.DataFrame(), MEMBERS_SCHEMA), excluded_count

    # Normalize State_Abbr and fail closed if any non-2-letter or "USA" code leaked through
    state_abbr = normalize_state_abbr(filtered["state_abbrev"])
    if (state_abbr == "USA").fillna(False).any():
        raise ValueError("Voteview House/Senate slice unexpectedly contains state_abbrev='USA'.")

    congress = _coerce_nullable_int(filtered["congress"])
    if congress.isna().any():
        raise ValueError(f"Voteview CSV {csv_path} contains missing/invalid congress values.")

    congress_start_year = congress * 2 + 1787
    congress_end_year = congress_start_year + 2
    election_year = congress_start_year - 1
    party_code = _coerce_nullable_int(filtered["party_code"])

    def _opt_int(col: str) -> pd.Series:
        if col in filtered.columns:
            return _coerce_nullable_int(filtered[col])
        return pd.Series([pd.NA] * len(filtered), dtype=pd.ArrowDtype(pa.int64()))

    def _opt_float(col: str) -> pd.Series:
        if col in filtered.columns:
            return pd.to_numeric(filtered[col], errors="coerce")
        return pd.Series([np.nan] * len(filtered), dtype="float64")

    def _opt_str(col: str) -> pd.Series:
        if col in filtered.columns:
            return clean_opt_str(filtered[col])
        return pd.Series([pd.NA] * len(filtered), dtype=pd.ArrowDtype(pa.string()))

    df = pd.DataFrame(
        {
            "congress": congress,
            "congress_start_year": congress_start_year,
            "congress_end_year": congress_end_year,
            "election_year": election_year,
            "State_Abbr": state_abbr,
            "chamber": clean_opt_str(filtered["chamber"]),
            "district_code": _opt_int("district_code"),
            "icpsr": (
                _normalize_icpsr_id(filtered["icpsr"])
                if "icpsr" in filtered.columns
                else pd.Series([pd.NA] * len(filtered), dtype=pd.ArrowDtype(pa.string()))
            ),
            "state_icpsr": _opt_int("state_icpsr"),
            "bioguide_id": _opt_str("bioguide_id"),
            "legislator_name": clean_opt_str(filtered["bioname"]),
            "party_code": party_code,
            "party_group": _classify_party_group(party_code),
            "occupancy": _opt_int("occupancy"),
            "last_means": _opt_int("last_means"),
            "born": _opt_int("born"),
            "died": _opt_int("died"),
            "nominate_dim1": _opt_float("nominate_dim1"),
            "nominate_dim2": _opt_float("nominate_dim2"),
            "nominate_log_likelihood": _opt_float("nominate_log_likelihood"),
            "nominate_geo_mean_probability": _opt_float("nominate_geo_mean_probability"),
            "nominate_number_of_votes": _opt_int("nominate_number_of_votes"),
            "nominate_number_of_errors": _opt_int("nominate_number_of_errors"),
            "conditional": _opt_str("conditional"),
            "nokken_poole_dim1": _opt_float("nokken_poole_dim1"),
            "nokken_poole_dim2": _opt_float("nokken_poole_dim2"),
        }
    )
    return apply_arrow_schema(df, MEMBERS_SCHEMA).reset_index(drop=True), excluded_count


def build_state_delegation_summary(members_df: pd.DataFrame) -> pd.DataFrame:
    """Build `voter_aggregate` state x congress delegation ideology & party-share summary."""
    if members_df.empty:
        return apply_arrow_schema(pd.DataFrame(), STATE_DELEGATION_SCHEMA)

    rows: list[dict[str, Any]] = []
    for (cong, state_abbr), grp in members_df.groupby(["congress", "State_Abbr"], sort=True):
        cong_i = int(cong)
        start_y = cong_i * 2 + 1787
        n_total = len(grp)
        house_cnt = int((grp["chamber"] == "House").sum())
        senate_cnt = int((grp["chamber"] == "Senate").sum())

        dim1 = pd.to_numeric(grp["nominate_dim1"], errors="coerce").dropna()
        dim2 = pd.to_numeric(grp["nominate_dim2"], errors="coerce").dropna()
        mean_d1 = float(dim1.mean()) if not dim1.empty else np.nan
        sd_d1 = float(dim1.std(ddof=1)) if len(dim1) >= 2 else np.nan
        mean_d2 = float(dim2.mean()) if not dim2.empty else np.nan

        pcode = pd.to_numeric(grp["party_code"], errors="coerce")
        dem_cnt = int((pcode == PARTY_CODE_DEM).sum())
        rep_cnt = int((pcode == PARTY_CODE_REP).sum())
        other_cnt = n_total - dem_cnt - rep_cnt

        rows.append(
            {
                "congress": cong_i,
                "congress_start_year": start_y,
                "congress_end_year": start_y + 2,
                "election_year": start_y - 1,
                "State_Abbr": str(state_abbr),
                "delegation_size": n_total,
                "house_member_count": house_cnt,
                "senate_member_count": senate_cnt,
                "nominate_dim1_n": int(len(dim1)),
                "mean_nominate_dim1": mean_d1,
                "sd_nominate_dim1": sd_d1,
                "mean_nominate_dim2": mean_d2,
                "dem_count": dem_cnt,
                "rep_count": rep_cnt,
                "other_party_count": other_cnt,
                "dem_share": dem_cnt / n_total if n_total > 0 else np.nan,
                "rep_share": rep_cnt / n_total if n_total > 0 else np.nan,
            }
        )

    return apply_arrow_schema(pd.DataFrame(rows), STATE_DELEGATION_SCHEMA).reset_index(drop=True)


def build_voteview(
    data_dir: Path | None = None,
    *,
    members_url: str = VOTEVIEW_MEMBERS_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> VoteviewBuildResult:
    """Download, filter, aggregate, and write receipt-backed Voteview Parquet outputs."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport

    raw_csv, raw_sha = fetch_with_content_guard(
        members_url,
        paths.raw_dir / "HSall_members.csv",
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="Voteview HSall_members.csv",
    )

    members_df, excluded_pres = parse_voteview_members(raw_csv)
    delegation_df = build_state_delegation_summary(members_df)
    max_cong = int(members_df["congress"].max()) if not members_df.empty else None

    members_pq, members_rec = write_parquet_with_receipt(
        members_df,
        paths.external_dir / "voteview_members.parquet",
        source_urls=[members_url],
        entity_grain=MEMBER_ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"HSall_members.csv": raw_sha},
        extra_meta={
            "excluded_non_congressional_rows": excluded_pres,
            "max_congress": max_cong,
        },
    )
    deleg_pq, deleg_rec = write_parquet_with_receipt(
        delegation_df,
        paths.external_dir / "voteview_state_delegation.parquet",
        source_urls=[members_url],
        entity_grain=DELEGATION_ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"HSall_members.csv": raw_sha},
        extra_meta={
            "excluded_non_congressional_rows": excluded_pres,
            "max_congress": max_cong,
            "derived_from": "HSall_members.csv",
        },
    )

    logger.success(
        f"Built Voteview governance artifacts: members={len(members_df)}, "
        f"state_delegations={len(delegation_df)}, excluded={excluded_pres}, "
        f"max_congress={max_cong}"
    )
    return VoteviewBuildResult(
        paths=paths,
        members_parquet=members_pq,
        members_receipt=members_rec,
        delegation_parquet=deleg_pq,
        delegation_receipt=deleg_rec,
        member_count=len(members_df),
        delegation_row_count=len(delegation_df),
        excluded_president_count=excluded_pres,
        max_congress=max_cong,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Voteview Congressional DW-NOMINATE member & state-delegation data."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached HSall_members.csv offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_voteview(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()
