"""Tier A connector for the Grumbach State Democracy Index 2.0 (UC Berkeley).

Fetches and normalizes:
1. ``SDI_2.0.csv`` (1,200 rows = 50 states x 2000-2023, no DC) with MCMC and additive state
   democracy scores.
2. ``SDI_2.0_item_data.csv`` (1,200 rows x 54 indicators) with full state names mapped to
   2-letter ``State_Abbr``.

PII-guard naming note:
Upstream ``SDI_2.0_item_data.csv`` names two state voter-identification *policy* indicators
``voterid_any_new`` and ``voterid_photo``. Because ``companions.common``'s global PII regex blocks
tokens matching ``voter_?id``, these policy-law columns are explicitly renamed to
``voter_identification_law_any_new`` and ``voter_identification_law_photo`` so policy indicators
are preserved losslessly without weakening the voter-ID PII guard.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, normalize_year_state_keys

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "policy/sdi"

SDI_SCORES_URL: str = (
    "https://democracypolicylab.berkeley.edu/wp-content/uploads/2025/01/SDI_2.0.csv"
)
SDI_ITEMS_URL: str = (
    "https://democracypolicylab.berkeley.edu/wp-content/uploads/2025/01/SDI_2.0_item_data.csv"
)
SDI_VARIABLES_URL: str = (
    "https://democracypolicylab.berkeley.edu/wp-content/uploads/2025/01/SDI_2.0_variables_list.csv"
)

SDI_SCORES_FILENAME: str = "SDI_2.0.csv"
SDI_ITEMS_FILENAME: str = "SDI_2.0_item_data.csv"

SDI_SCORES_PARQUET_NAME: str = "sdi_2_0_scores.parquet"
SDI_ITEMS_PARQUET_NAME: str = "sdi_2_0_items.parquet"
SDI_PANEL_PARQUET_NAME: str = "sdi_2_0_panel.parquet"

STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "PUERTO RICO": "PR",
    "AMERICAN SAMOA": "AS",
    "GUAM": "GU",
    "NORTHERN MARIANA ISLANDS": "MP",
    "U.S. VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
}

# Policy-indicator columns whose upstream names collide with global PII token `voter_?id`.
SDI_ITEM_PII_SAFE_RENAMES: dict[str, str] = {
    "voterid_any_new": "voter_identification_law_any_new",
    "voterid_photo": "voter_identification_law_photo",
}

_SDI_SCORES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_name", pa.string()),
    ("democracy_mcmc", pa.float64()),
    ("democracy_mcmc_sd", pa.float64()),
    ("democracy_mcmc_se", pa.float64()),
    ("democracy_additive", pa.float64()),
)

_SDI_ITEMS_CORE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_name", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

_SDI_SCORES_REL = RelationshipSpec(
    from_columns=("Year", "State_Abbr"),
    to_dataset="sdi_2_0_scores",
    to_columns=("Year", "State_Abbr"),
    relationship_type="foreignKey",
    cardinality="one_to_one",
    description="1:1 join to sdi_2_0_scores on (Year, State_Abbr).",
)

_SDI_ITEMS_REL = RelationshipSpec(
    from_columns=("Year", "State_Abbr"),
    to_dataset="sdi_2_0_items",
    to_columns=("Year", "State_Abbr"),
    relationship_type="foreignKey",
    cardinality="one_to_one",
    description="1:1 join to sdi_2_0_items on (Year, State_Abbr).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "sdi_2_0_scores": DatasetSpec(
        dataset_id="policy_sdi_2_0_scores",
        table_name="sdi_2_0_scores",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Grumbach State Democracy Index 2.0 covers 50 U.S. states across annual calendar "
            "years 2000-2023 (1,200 rows; omits DC and U.S. territories).",
        ),
        description=(
            "Grumbach State Democracy Index (SDI) 2.0 annual state MCMC and additive democracy "
            "scores (2000-2023)."
        ),
        physical_name=SDI_SCORES_PARQUET_NAME,
        tags=("policy", "sdi", "democracy-index"),
    ),
    "sdi_2_0_items": DatasetSpec(
        dataset_id="policy_sdi_2_0_items",
        table_name="sdi_2_0_items",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "54 annual state policy indicators (50 states x 2000-2023; omits DC); upstream "
            "voterid_* policy indicators are renamed to voter_identification_law_* for PII-guard "
            "clarity.",
        ),
        description=(
            "Grumbach State Democracy Index (SDI) 2.0 component policy indicators (54 items, "
            "2000-2023)."
        ),
        physical_name=SDI_ITEMS_PARQUET_NAME,
        tags=("policy", "sdi", "policy-indicators"),
    ),
    "sdi_2_0_panel": DatasetSpec(
        dataset_id="policy_sdi_2_0_panel",
        table_name="sdi_2_0_panel",
        tier=TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL, _SDI_SCORES_REL, _SDI_ITEMS_REL),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived 1:1 outer join of sdi_2_0_scores and sdi_2_0_items on (Year, State_Abbr) "
            "covering 50 states across 2000-2023.",
        ),
        description=(
            "Combined Grumbach State Democracy Index (SDI) 2.0 scores and 54-indicator panel "
            "keyed by (Year, State_Abbr)."
        ),
        physical_name=SDI_PANEL_PARQUET_NAME,
        tags=("policy", "sdi", "democracy-index", "panel"),
    ),
}


def map_state_name_to_abbr(series: pd.Series, *, context: str = "SDI") -> pd.Series:
    """Map full U.S. state/territory names (or 2-letter codes) to uppercase ``State_Abbr``."""
    mapped: list[str] = []
    unknown: list[str] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            raise ValueError(f"{context} contains null state name.")
        cleaned = str(raw).strip()
        upper = cleaned.upper()
        if len(upper) == 2 and upper.isalpha():
            mapped.append(upper)
        elif upper in STATE_NAME_TO_ABBR:
            mapped.append(STATE_NAME_TO_ABBR[upper])
        else:
            unknown.append(cleaned)
    if unknown:
        raise ValueError(f"{context} contains unrecognized state name(s): {unknown[:10]}")
    return normalize_state_abbr(pd.Series(mapped, index=series.index))


def parse_sdi_scores(csv_path: Path) -> pd.DataFrame:
    """Parse ``SDI_2.0.csv`` into an Arrow-typed, `(Year, State_Abbr)`-keyed DataFrame."""
    raw = pd.read_csv(Path(csv_path))
    required = {
        "state",
        "year",
        "democracy_mcmc",
        "democracy_mcmc_sd",
        "democracy_mcmc_se",
        "democracy_additive",
    }
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"SDI 2.0 scores CSV {csv_path} missing required columns: {missing}")

    out = pd.DataFrame(index=raw.index)
    out["Year"] = raw["year"]
    if "st" in raw.columns and raw["st"].notna().all():
        out["State_Abbr"] = normalize_state_abbr(raw["st"])
    else:
        out["State_Abbr"] = map_state_name_to_abbr(raw["state"], context=f"SDI ({csv_path.name})")
    out["state_name"] = clean_opt_str(raw["state"])
    for col in ("democracy_mcmc", "democracy_mcmc_sd", "democracy_mcmc_se", "democracy_additive"):
        out[col] = pd.to_numeric(raw[col], errors="coerce")

    out = normalize_year_state_keys(
        out, context=f"SDI scores ({csv_path.name})", require_unique=True
    )
    out = out.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(out, _SDI_SCORES_SCHEMA)


def parse_sdi_items(csv_path: Path) -> pd.DataFrame:
    """Parse ``SDI_2.0_item_data.csv`` (54 indicators) into an Arrow-typed DataFrame."""
    raw = pd.read_csv(Path(csv_path))
    required = {"state", "year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"SDI 2.0 item CSV {csv_path} missing required columns: {missing}")

    out = pd.DataFrame(index=raw.index)
    out["Year"] = raw["year"]
    out["State_Abbr"] = map_state_name_to_abbr(raw["state"], context=f"SDI items ({csv_path.name})")
    out["state_name"] = clean_opt_str(raw["state"])

    indicator_cols: list[str] = []
    for col in raw.columns:
        if col in {"state", "year", "st"}:
            continue
        target_col = SDI_ITEM_PII_SAFE_RENAMES.get(col, col)
        out[target_col] = pd.to_numeric(raw[col], errors="coerce")
        indicator_cols.append(target_col)

    out = normalize_year_state_keys(
        out, context=f"SDI items ({csv_path.name})", require_unique=True
    )
    out = out.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    schema: list[tuple[str, pa.DataType]] = list(_SDI_ITEMS_CORE_SCHEMA) + [
        (col, pa.float64()) for col in indicator_cols
    ]
    return apply_arrow_schema(out, schema)


def build_sdi_panel(scores_df: pd.DataFrame, items_df: pd.DataFrame) -> pd.DataFrame:
    """Join SDI 2.0 scores and 54-indicator item data 1:1 on ``(Year, State_Abbr)``."""
    item_cols = [c for c in items_df.columns if c not in {"state_name"}]
    merged = scores_df.merge(
        items_df.loc[:, item_cols],
        on=["Year", "State_Abbr"],
        how="outer",
        validate="one_to_one",
    )
    merged = normalize_year_state_keys(merged, context="SDI 2.0 panel", require_unique=True)
    return merged.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)


def run(
    data_dir: Path | None = None,
    *,
    scores_url: str = SDI_SCORES_URL,
    items_url: str = SDI_ITEMS_URL,
    scores_path: Path | None = None,
    items_path: Path | None = None,
    include_items: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, Path]:
    """Fetch (or load cached/local) Grumbach SDI 2.0 CSVs and write receipt-backed Parquets."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    scores_out = paths.external_dir / SDI_SCORES_PARQUET_NAME
    items_out = paths.external_dir / SDI_ITEMS_PARQUET_NAME
    panel_out = paths.external_dir / SDI_PANEL_PARQUET_NAME

    if offline and scores_path is None and not (paths.raw_dir / SDI_SCORES_FILENAME).is_file():
        verify_parquet_receipt(scores_out)
        outputs: dict[str, Path] = {"sdi_scores": scores_out}
        if include_items and items_out.is_file():
            verify_parquet_receipt(items_out)
            outputs["sdi_items"] = items_out
        if include_items and panel_out.is_file():
            verify_parquet_receipt(panel_out)
            outputs["sdi_panel"] = panel_out
        return outputs

    if scores_path is not None:
        raw_scores = Path(scores_path)
        scores_sha = file_sha256(raw_scores)
        scores_sources = [str(raw_scores)]
    else:
        raw_scores, scores_sha = fetch_with_content_guard(
            scores_url,
            paths.raw_dir / SDI_SCORES_FILENAME,
            tier=TIER,
            expected_kind="csv",
            transport=transport,
            offline=offline,
            label="Grumbach SDI 2.0 Scores",
        )
        scores_sources = [scores_url]

    scores_df = parse_sdi_scores(raw_scores)
    scores_pq, _ = write_parquet_with_receipt(
        scores_df,
        scores_out,
        source_urls=scores_sources,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=scores_sha,
        extra_meta={
            "year_min": int(scores_df["Year"].min()),
            "year_max": int(scores_df["Year"].max()),
            "state_count": int(scores_df["State_Abbr"].nunique()),
        },
    )
    logger.success(f"SDI 2.0 scores written: {scores_pq} ({len(scores_df)} rows).")
    outputs = {"sdi_scores": scores_pq}

    if include_items:
        if items_path is not None:
            raw_items = Path(items_path)
            items_sha = file_sha256(raw_items)
            items_sources = [str(raw_items)]
        else:
            raw_items, items_sha = fetch_with_content_guard(
                items_url,
                paths.raw_dir / SDI_ITEMS_FILENAME,
                tier=TIER,
                expected_kind="csv",
                transport=transport,
                offline=offline,
                label="Grumbach SDI 2.0 Item Data",
            )
            items_sources = [items_url]

        items_df = parse_sdi_items(raw_items)
        items_pq, _ = write_parquet_with_receipt(
            items_df,
            items_out,
            source_urls=items_sources,
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256=items_sha,
            extra_meta={
                "indicator_count": int(items_df.shape[1] - 3),
                "pii_safe_renames": dict(SDI_ITEM_PII_SAFE_RENAMES),
            },
        )
        outputs["sdi_items"] = items_pq

        panel_df = build_sdi_panel(scores_df, items_df)
        panel_pq, _ = write_parquet_with_receipt(
            panel_df,
            panel_out,
            source_urls=scores_sources + items_sources,
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={"scores": scores_sha, "items": items_sha},
            extra_meta={
                "year_min": int(panel_df["Year"].min()),
                "year_max": int(panel_df["Year"].max()),
                "state_count": int(panel_df["State_Abbr"].nunique()),
            },
        )
        outputs["sdi_panel"] = panel_pq
        logger.success(
            f"SDI 2.0 items ({items_df.shape[1] - 3} indicators) and panel written: {panel_pq}."
        )

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Fetch and normalize Grumbach SDI 2.0 datasets.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--scores-path", type=Path, default=None, help="Local SDI_2.0.csv path.")
    parser.add_argument(
        "--items-path", type=Path, default=None, help="Local SDI_2.0_item_data.csv path."
    )
    parser.add_argument("--no-items", action="store_true", help="Skip 54-indicator item CSV.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline cached-only mode.")
    args = parser.parse_args(argv)
    run(
        data_dir=args.data_dir,
        scores_path=args.scores_path,
        items_path=args.items_path,
        include_items=not args.no_items,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
