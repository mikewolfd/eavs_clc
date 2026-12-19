"""Tier C connector for Movement Advancement Project (MAP) Democracy Maps policy scores.

Ingests locally harvested MAP Democracy Maps overall policy scores CSV (51 jurisdictions:
50 states + DC), maps ``State_Full -> State_Abbr``, parses fraction strings such as
``"1.75/5"`` or ``"-3/6"`` into numeric ``score_num``, ``score_den``, and ``score_pct``, and
emits both wide state-level and long category-level receipt-backed Parquets.

Also exposes ``load_eric_membership_timeline`` to load the curated first-party
``eavs/assets/eric_membership_timeline.csv`` cleanly alongside state policy benchmarks.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import re
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, normalize_year_state_keys

TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "policy/map_scores"

MAP_DEMOCRACY_MAPS_URL: str = "https://www.mapresearch.org/democracy-maps/overall_policy_scores"
DEFAULT_MAP_YEAR: int = 2026
DEFAULT_RAW_FILENAME: str = "map_overall_policy_scores_2026.csv"
ERIC_TIMELINE_ASSET_PATH: Path = (
    Path(__file__).resolve().parents[2] / "eavs" / "assets" / "eric_membership_timeline.csv"
)

MAP_CATEGORY_COLUMNS: tuple[tuple[str, str], ...] = (
    ("Voter Registration", "voter_registration"),
    ("Representation & Participation", "representation_participation"),
    ("Voting in Person", "voting_in_person"),
    ("Voting by Mail", "voting_by_mail"),
    ("Election Security", "election_security"),
    ("Independence & Integrity", "independence_integrity"),
)

STATE_FULL_TO_ABBR: dict[str, str] = {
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

_FRACTION_RE = re.compile(r"^\s*([+-]?\d+(?:\.\d+)?)\s*/\s*([+-]?\d+(?:\.\d+)?)\s*$")

_MAP_WIDE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("State_Full", pa.string()),
    *(
        col_spec
        for _, slug in MAP_CATEGORY_COLUMNS
        for col_spec in (
            (f"{slug}_raw", pa.string()),
            (f"{slug}_score_num", pa.float64()),
            (f"{slug}_score_den", pa.float64()),
            (f"{slug}_score_pct", pa.float64()),
        )
    ),
    ("overall_score", pa.float64()),
    ("overall_score_den", pa.float64()),
    ("overall_score_pct", pa.float64()),
    ("category_sum_check", pa.float64()),
)

_MAP_LONG_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("State_Full", pa.string()),
    ("category", pa.string()),
    ("category_label", pa.string()),
    ("raw_fraction", pa.string()),
    ("score_num", pa.float64()),
    ("score_den", pa.float64()),
    ("score_pct", pa.float64()),
    ("overall_score", pa.float64()),
)

_ERIC_TIMELINE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("state_fips", pa.string()),
    ("membership_spell", pa.int64()),
    ("join_date", pa.string()),
    ("join_date_precision", pa.string()),
    ("exit_announced_date", pa.string()),
    ("exit_effective_date", pa.string()),
    ("exit_operational_date", pa.string()),
    ("is_currently_active", pa.bool_()),
    ("primary_source_url", pa.string()),
    ("notes", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

_MAP_WIDE_REL = RelationshipSpec(
    from_columns=("Year", "State_Abbr"),
    to_dataset=f"map_scores_{DEFAULT_MAP_YEAR}",
    to_columns=("Year", "State_Abbr"),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        f"Foreign key linking long category rows to wide state summary "
        f"map_scores_{DEFAULT_MAP_YEAR}(Year, State_Abbr)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    f"map_scores_{DEFAULT_MAP_YEAR}": DatasetSpec(
        dataset_id=f"policy_map_scores_{DEFAULT_MAP_YEAR}",
        table_name=f"map_scores_{DEFAULT_MAP_YEAR}",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Tier C Movement Advancement Project (MAP) Democracy Maps state policy scores "
            "(50 states + DC; omits territories); requires local harvested CSV.",
        ),
        description=(
            "Wide state-level MAP Democracy Maps overall and 6-category election policy scores."
        ),
        physical_name=f"map_scores_{DEFAULT_MAP_YEAR}.parquet",
        tags=("policy", "map-scores", "democracy-maps"),
    ),
    f"map_scores_long_{DEFAULT_MAP_YEAR}": DatasetSpec(
        dataset_id=f"policy_map_scores_long_{DEFAULT_MAP_YEAR}",
        table_name=f"map_scores_long_{DEFAULT_MAP_YEAR}",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "category"),
        relationships=(_STATE_DIM_REL, _MAP_WIDE_REL),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Long category-level view of Tier C MAP Democracy Maps policy scores (6 categories "
            "per jurisdiction; 50 states + DC).",
        ),
        description=(
            "Long state-by-category MAP Democracy Maps election policy fraction scores and "
            "percentages."
        ),
        physical_name=f"map_scores_long_{DEFAULT_MAP_YEAR}.parquet",
        tags=("policy", "map-scores", "democracy-maps"),
    ),
}


def parse_fraction_score(value: object) -> tuple[float | None, float | None, float | None]:
    """Parse a MAP fraction string like ``'1.75/5'`` or ``'-3/6'`` into ``(num, den, pct)``."""
    if value is None or pd.isna(value):
        return None, None, None
    text = str(value).strip()
    if not text:
        return None, None, None
    match = _FRACTION_RE.match(text)
    if not match:
        raise ValueError(f"Malformed MAP fraction score: {value!r}")
    num = float(match.group(1))
    den = float(match.group(2))
    if den <= 0.0:
        raise ValueError(f"Non-positive denominator in MAP fraction score: {value!r}")
    return num, den, num / den


def _map_state_full(series: pd.Series) -> pd.Series:
    mapped: list[str] = []
    unknown: list[str] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            raise ValueError("MAP scores CSV contains null State value.")
        text = str(raw).strip()
        upper = text.upper()
        if upper in STATE_FULL_TO_ABBR:
            mapped.append(STATE_FULL_TO_ABBR[upper])
        elif len(upper) == 2 and upper.isalpha():
            mapped.append(upper)
        else:
            unknown.append(text)
    if unknown:
        raise ValueError(f"Unrecognized State_Full value(s) in MAP scores CSV: {unknown[:10]}")
    return normalize_state_abbr(pd.Series(mapped, index=series.index))


def parse_map_scores(
    csv_path: Path,
    *,
    year: int = DEFAULT_MAP_YEAR,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse MAP Democracy Maps policy scores CSV into ``(wide_df, long_df)``.

    ``wide_df`` has one row per ``(Year, State_Abbr)`` with ``{cat}_score_num``,
    ``{cat}_score_den``, ``{cat}_score_pct``, and overall score proportions.
    ``long_df`` has one row per ``(Year, State_Abbr, category)`` exposing ``score_num``,
    ``score_den``, and ``score_pct`` directly.
    """
    raw = pd.read_csv(Path(csv_path))
    raw.columns = [str(c).strip() for c in raw.columns]

    expected_cols = ["State", *(lbl for lbl, _ in MAP_CATEGORY_COLUMNS), "OverallScore"]
    missing = [col for col in expected_cols if col not in raw.columns]
    if missing:
        raise ValueError(f"MAP scores CSV {csv_path} missing required columns: {missing}")

    state_abbr = _map_state_full(raw["State"])
    state_full = clean_opt_str(raw["State"])
    overall_num = pd.to_numeric(raw["OverallScore"], errors="raise")

    wide_records: list[dict[str, Any]] = []
    long_records: list[dict[str, Any]] = []

    for idx in range(len(raw)):
        abbr = str(state_abbr.iloc[idx])
        full = str(state_full.iloc[idx])
        overall_val = float(overall_num.iloc[idx])
        wrec: dict[str, Any] = {
            "Year": int(year),
            "State_Abbr": abbr,
            "State_Full": full,
        }
        cat_num_sum = 0.0
        cat_den_sum = 0.0
        for label, slug in MAP_CATEGORY_COLUMNS:
            raw_frac = str(raw.at[idx, label]).strip()
            num, den, pct = parse_fraction_score(raw_frac)
            wrec[f"{slug}_raw"] = raw_frac
            wrec[f"{slug}_score_num"] = num
            wrec[f"{slug}_score_den"] = den
            wrec[f"{slug}_score_pct"] = pct
            if num is not None:
                cat_num_sum += num
            if den is not None:
                cat_den_sum += den
            long_records.append(
                {
                    "Year": int(year),
                    "State_Abbr": abbr,
                    "State_Full": full,
                    "category": slug,
                    "category_label": label,
                    "raw_fraction": raw_frac,
                    "score_num": num,
                    "score_den": den,
                    "score_pct": pct,
                    "overall_score": overall_val,
                }
            )
        wrec["overall_score"] = overall_val
        wrec["overall_score_den"] = cat_den_sum if cat_den_sum > 0 else None
        wrec["overall_score_pct"] = (overall_val / cat_den_sum) if cat_den_sum > 0 else None
        wrec["category_sum_check"] = cat_num_sum
        wide_records.append(wrec)

    wide_df = pd.DataFrame(wide_records)
    wide_df = normalize_year_state_keys(
        wide_df, context=f"MAP scores wide ({csv_path.name})", require_unique=True
    )
    wide_df = wide_df.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)

    wide_df = apply_arrow_schema(wide_df, _MAP_WIDE_SCHEMA)

    long_df = pd.DataFrame(long_records)
    long_df = normalize_year_state_keys(
        long_df, context=f"MAP scores long ({csv_path.name})", require_unique=False
    )
    if long_df.duplicated(subset=["Year", "State_Abbr", "category"]).any():
        raise ValueError("MAP scores long table has duplicate (Year, State_Abbr, category) keys.")
    long_df = long_df.sort_values(["Year", "State_Abbr", "category"], kind="mergesort").reset_index(
        drop=True
    )
    long_df = apply_arrow_schema(long_df, _MAP_LONG_SCHEMA)
    return wide_df, long_df


def load_eric_membership_timeline(path: Path | None = None) -> pd.DataFrame:
    """Load the curated ``eric_membership_timeline.csv`` asset with normalized keys and dtypes."""
    src = ERIC_TIMELINE_ASSET_PATH if path is None else Path(path)
    raw = pd.read_csv(src, dtype=str, keep_default_na=True)
    required = {"state_abbr", "state_fips", "membership_spell", "join_date"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"ERIC membership timeline CSV {src} missing columns: {missing}")

    out = pd.DataFrame(index=raw.index)
    out["State_Abbr"] = normalize_state_abbr(raw["state_abbr"])
    out["state_fips"] = clean_opt_str(raw["state_fips"].astype("string").str.strip().str.zfill(2))
    out["membership_spell"] = pd.to_numeric(raw["membership_spell"], errors="raise")
    for col in (
        "join_date",
        "join_date_precision",
        "exit_announced_date",
        "exit_effective_date",
        "exit_operational_date",
        "primary_source_url",
        "notes",
    ):
        out[col] = clean_opt_str(raw[col]) if col in raw.columns else pd.NA
    out["is_currently_active"] = out["exit_effective_date"].isna()
    out = out.sort_values(["State_Abbr", "membership_spell"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(out, _ERIC_TIMELINE_SCHEMA)


def run(
    data_dir: Path | None = None,
    *,
    source_csv: Path | None = None,
    year: int = DEFAULT_MAP_YEAR,
    offline: bool = False,
) -> dict[str, Path]:
    """Ingest local MAP Democracy Maps CSV (or verify Tier C receipts offline)."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    wide_out = paths.external_dir / f"map_scores_{year}.parquet"
    long_out = paths.external_dir / f"map_scores_long_{year}.parquet"
    default_raw = paths.raw_dir / f"map_overall_policy_scores_{year}.csv"

    if offline and source_csv is None and not default_raw.is_file():
        verify_parquet_receipt(wide_out)
        verify_parquet_receipt(long_out)
        return {"map_scores": wide_out, "map_scores_long": long_out}

    csv_path = Path(source_csv) if source_csv is not None else default_raw
    if not csv_path.is_file():
        raise FileNotFoundError(
            f"Tier C MAP policy scores CSV not found at {csv_path}. "
            "Pass --source-csv pointing to a locally harvested MAP CSV."
        )

    raw_sha = file_sha256(csv_path)
    wide_df, long_df = parse_map_scores(csv_path, year=year)

    wide_pq, _ = write_parquet_with_receipt(
        wide_df,
        wide_out,
        source_urls=[MAP_DEMOCRACY_MAPS_URL, str(csv_path)],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_sha,
        extra_meta={"year": int(year), "jurisdiction_count": int(len(wide_df))},
    )
    long_pq, _ = write_parquet_with_receipt(
        long_df,
        long_out,
        source_urls=[MAP_DEMOCRACY_MAPS_URL, str(csv_path)],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_sha,
        extra_meta={
            "year": int(year),
            "jurisdiction_count": int(wide_df["State_Abbr"].nunique()),
            "category_count": len(MAP_CATEGORY_COLUMNS),
        },
    )
    logger.success(
        f"MAP scores written: {wide_pq} ({len(wide_df)} jurisdictions) & "
        f"{long_pq} ({len(long_df)} category rows)."
    )
    return {"map_scores": wide_pq, "map_scores_long": long_pq}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Normalize Tier C MAP Democracy Maps CSV.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--source-csv", type=Path, default=None, help="Local MAP scores CSV.")
    parser.add_argument("--year", type=int, default=DEFAULT_MAP_YEAR, help="Policy score year.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify existing Tier C Parquet receipts offline.",
    )
    args = parser.parse_args(argv)
    run(
        data_dir=args.data_dir,
        source_csv=args.source_csv,
        year=args.year,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
