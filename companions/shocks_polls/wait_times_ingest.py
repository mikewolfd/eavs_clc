"""Pure 8-dependency Tier C reader and ODCS contract definitions for polling wait times.

Consumes immutable, receipt-backed Parquet artifacts produced externally by:
1. ``workers/wait_time_poller/`` (Cloudflare Worker polling live county ArcGIS wait-time feeds
   into immutable per-tick ``.ndjson.gz`` bundles, compacted offline into
   ``polling_wait_times_telemetry.parquet``).
2. ``scripts/dreams/wait_times_mrp/`` (county-level polling consolidation shock, catchment-radius
   jump, density-calibrated site load, LODES8, NOAA, and CT-bridged CES covariates in
   ``county_polling_shock_features.parquet``).

Methodological and privacy guardrails:
- Strict positive column allowlist projection (`project_allowlist_columns`) before every write so
  upstream staff/GIS audit fields (`Editor`, `Creator`, `last_edited_user`, `pocname`, `pocphone`,
  `pocemail`) can never enter normalized Parquet tables.
- Explicitly tags `wait_measurement_type` (`continuous` vs `coded_interval_right_censored`) so
  right-censored coded interval feeds (such as LA County's 6-bin domain censored at `61 = >1 hour`)
  are never blindly pooled with exact continuous minutes, and keeps live telemetry strictly
  separate from SPAE 5-bin ordinal survey responses.
- Zero network calls and zero non-allowlisted runtime imports (pure stdlib + 8 pinned deps).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
import gzip
import json
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "wait_times_ingest"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "public_facility"
CONNECTOR_SUBDIR: str = "shocks_polls/wait_times"

WAIT_TIMES_TELEMETRY_PARQUET_NAME: str = "polling_wait_times_telemetry.parquet"
COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME: str = "county_polling_shock_features.parquet"

VALID_WAIT_MEASUREMENT_TYPES: frozenset[str] = frozenset(
    {"continuous", "coded_interval_right_censored"}
)
VALID_CONSOLIDATION_SHOCK_SOURCES: frozenset[str] = frozenset(
    {"eavs_2020_2024", "publici_2012_2020", "both", "no_spike"}
)

WAIT_TIMES_TELEMETRY_ALLOWLIST: tuple[str, ...] = (
    "site_id",
    "facility_name",
    "county_fips_2022",
    "state_abbr",
    "lat",
    "lon",
    "wait_minutes",
    "wait_category",
    "wait_measurement_type",
    "people_in_line",
    "site_status",
    "source_edit_utc",
    "polled_utc",
)

POLLING_WAIT_TIMES_TELEMETRY_SCHEMA: pa.Schema = pa.schema(
    [
        ("site_id", pa.string()),
        ("facility_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("wait_minutes", pa.float64()),
        ("wait_category", pa.string()),
        ("wait_measurement_type", pa.string()),
        ("people_in_line", pa.int64()),
        ("site_status", pa.string()),
        ("source_edit_utc", pa.string()),
        ("polled_utc", pa.string()),
    ]
)

COUNTY_POLLING_SHOCK_FEATURES_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("eavs_active_voters_2024", pa.float64()),
        ("eavs_active_voters_2020", pa.float64()),
        ("eavs_turnout_tot_2024", pa.float64()),
        ("eavs_turnout_ed_2024", pa.float64()),
        ("eavs_turnout_ev_2024", pa.float64()),
        ("eavs_turnout_mail_2024", pa.float64()),
        ("eavs_inperson_ed_share_2024", pa.float64()),
        ("eavs_early_ev_share_2024", pa.float64()),
        ("eavs_mail_share_2024", pa.float64()),
        ("eavs_pollplace_ed_2024", pa.float64()),
        ("eavs_pollplace_ed_2020", pa.float64()),
        ("eavs_pollplace_ev_2024", pa.float64()),
        ("eavs_precinct_tot_2024", pa.float64()),
        ("eavs_pworker_tot_2024", pa.float64()),
        ("precincts_per_ed_site_2024", pa.float64()),
        ("vote_center_indicator", pa.bool_()),
        ("inperson_ed_voters_per_site", pa.float64()),
        ("eavs_site_load_pct_change_2020_2024", pa.float64()),
        ("publici_cycles_observed", pa.int64()),
        ("publici_latest_site_count", pa.int64()),
        ("publici_max_site_drop_pct", pa.float64()),
        ("publici_max_precincts_per_site_spike_pct", pa.float64()),
        ("publici_precinct_relocation_share", pa.float64()),
        ("publici_precinct_zip_change_share", pa.float64()),
        ("area_sqmi", pa.float64()),
        ("pop_total_2022", pa.float64()),
        ("pop_density_sqmi", pa.float64()),
        ("lodes_rac_total_jobs", pa.float64()),
        ("lodes_wac_total_jobs", pa.float64()),
        ("lodes_jobs_to_res_ratio", pa.float64()),
        ("lodes_commute_outflow_share", pa.float64()),
        ("lodes_commute_inflow_share", pa.float64()),
        ("catchment_radius_jump_miles", pa.float64()),
        ("site_load_spike_pct", pa.float64()),
        ("consolidation_load_spike_gt100pct", pa.bool_()),
        ("consolidation_shock_source", pa.string()),
        ("distance_jump_gt025mi", pa.bool_()),
        ("density_calibrated_site_load", pa.float64()),
        ("noaa_ed_prcp_mean_mm", pa.float64()),
        ("noaa_ed_rain_any_flag", pa.bool_()),
        ("noaa_ed_heavy_rain_flag", pa.bool_()),
        ("noaa_ed_snow_mean_mm", pa.float64()),
        ("noaa_ed_freeze_flag", pa.bool_()),
        ("noaa_ev_rainy_day_share", pa.float64()),
        ("ces_vv_turnout_rate", pa.float64()),
        ("ces_educ_ba_plus_share", pa.float64()),
        ("ces_effective_n", pa.float64()),
        ("ces_geo_bridged_ct_flag", pa.bool_()),
        ("has_paperless_dre_2024", pa.bool_()),
        ("registry_live_site_count", pa.int64()),
        ("spae_wait_valid_n", pa.int64()),
        ("spae_effective_n", pa.float64()),
        ("spae_wait_over_30m_share", pa.float64()),
    ]
)

COUNTY_POLLING_SHOCK_FEATURES_ALLOWLIST: tuple[str, ...] = tuple(
    field.name for field in COUNTY_POLLING_SHOCK_FEATURES_SCHEMA
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "polling_wait_times_telemetry": DatasetSpec(
        dataset_id="shocks_polls_polling_wait_times_telemetry",
        table_name="polling_wait_times_telemetry",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("site_id", "polled_utc"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Facility county_fips_2022 foreign key to single-PK dim_county_2022 "
                    "(2022+ vintage including CT Planning Regions 09110-09190)."
                ),
            ),
        ),
        concept_tags={
            "facility_name": "polling-place-site",
            "wait_minutes": "polling-wait-minutes",
        },
        caveats=(
            "Contains observed live polling-place wait telemetry projected through a strict "
            "13-column edge allowlist that drops Editor, Creator, last_edited_user, pocname, "
            "pocphone, and pocemail.",
            "wait_measurement_type distinguishes exact continuous minutes ('continuous') from "
            "right-censored coded interval feeds ('coded_interval_right_censored', e.g., LA "
            "County 6-bin coded domain censored at 61 = '>1 hour'); never pool coded intervals "
            "into continuous-minute summary statistics.",
            "Keep live telemetry strictly separate from SPAE 5-bin ordinal wait categories.",
        ),
        description=(
            "Observed county polling-place wait-time and line-length telemetry captured from "
            "verified ArcGIS FeatureServer feeds."
        ),
        physical_name=WAIT_TIMES_TELEMETRY_PARQUET_NAME,
        tags=("polling_places", "wait_times", "telemetry", "dream_5"),
    ),
    "county_polling_shock_features": DatasetSpec(
        dataset_id="shocks_polls_county_polling_shock_features",
        table_name="county_polling_shock_features",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County 2022-vintage FIPS foreign key to single-PK dim_county_2022 "
                    "(including CT Planning Regions 09110-09190)."
                ),
            ),
        ),
        caveats=(
            "consolidation_load_spike_gt100pct encodes >100% assigned-voter or site-consolidation "
            "load jumps across EAVS 2020-2024 (after entry-error plausibility filtering) and "
            "PublicI 2012-2020 cycles (requiring >=80% non-empty precinct_id coverage for "
            "precincts-per-site ratios; Abramson & Thrower 2025). consolidation_shock_source "
            "records 'no_spike' for observed non-shock counties and <NA> when unobserved.",
            "distance_jump_gt025mi uses county geometric catchment-radius expansion (from CDC SVI "
            "area_sqmi) combined with PublicI cross-ZIP precinct relocations (Cantoni 2020); "
            "street-network voter distance requires geocoded voter/precinct assignments.",
            "CES county benchmarks for Connecticut legacy counties (09001-09015) are bridged to "
            "2022 Planning Regions (09110-09190) using EAVS 2024 town registered-voter weights "
            "from eavs_geo_bridge (flagged via ces_geo_bridged_ct_flag).",
            "Never substitute raw registered_voters/polling_places ratios for calibrated "
            "wait-time estimates; SPAE survey wait bins remain distinct from continuous telemetry.",
        ),
        description=(
            "County-level polling-place consolidation shocks, distance jumps, density-calibrated "
            "site load, LODES8 commuting, NOAA Election Day weather, and CT-bridged CES features "
            "for small-area wait-time modeling."
        ),
        physical_name=COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME,
        tags=("polling_places", "wait_times", "shock_features", "mrp", "dream_5"),
    ),
}


def normalize_wait_times_telemetry(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize live polling wait-time telemetry."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), POLLING_WAIT_TIMES_TELEMETRY_SCHEMA)

    projected = project_allowlist_columns(df, WAIT_TIMES_TELEMETRY_ALLOWLIST, strict=True)
    out = projected.copy()
    out["site_id"] = clean_opt_str(out["site_id"])
    out["facility_name"] = clean_opt_str(out["facility_name"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["wait_category"] = clean_opt_str(out["wait_category"])
    out["wait_measurement_type"] = clean_opt_str(out["wait_measurement_type"])
    out["site_status"] = clean_opt_str(out["site_status"])
    out["source_edit_utc"] = clean_opt_str(out["source_edit_utc"])
    out["polled_utc"] = clean_opt_str(out["polled_utc"])

    for col in ("site_id", "county_fips_2022", "state_abbr", "wait_measurement_type", "polled_utc"):
        if out[col].isna().any():
            raise ValueError(f"Wait-time telemetry contains null required key values in {col!r}.")

    bad_mtypes = sorted(
        set(out["wait_measurement_type"].dropna().tolist()) - VALID_WAIT_MEASUREMENT_TYPES
    )
    if bad_mtypes:
        raise ValueError(
            f"Unsupported wait_measurement_type value(s): {bad_mtypes!r}; "
            f"expected subset of {sorted(VALID_WAIT_MEASUREMENT_TYPES)!r}."
        )

    for coord_col, lo, hi in (("lat", -90.0, 90.0), ("lon", -180.0, 180.0)):
        vals = pd.to_numeric(out[coord_col], errors="coerce").astype("float64")
        bad = (~np.isfinite(vals)) | (vals < lo) | (vals > hi)
        out[coord_col] = vals.mask(bad, np.nan)

    wait_vals = pd.to_numeric(out["wait_minutes"], errors="coerce").astype("float64")
    bad_wait = (~np.isfinite(wait_vals)) | (wait_vals < 0.0) | (wait_vals > 1440.0)
    out["wait_minutes"] = wait_vals.mask(bad_wait, np.nan)

    ppl_vals = pd.to_numeric(out["people_in_line"], errors="coerce")
    bad_ppl = (~np.isfinite(ppl_vals)) | (ppl_vals < 0.0) | (ppl_vals > 100_000.0)
    out["people_in_line"] = ppl_vals.mask(bad_ppl, np.nan).round().astype("Int64")

    out = out.drop_duplicates(subset=["site_id", "polled_utc"], keep="last").reset_index(drop=True)
    out = out.sort_values(["polled_utc", "county_fips_2022", "site_id"], kind="mergesort")
    out = out.reset_index(drop=True)
    typed = apply_arrow_schema(out, POLLING_WAIT_TIMES_TELEMETRY_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="polling_wait_times_telemetry",
    )
    return typed


def normalize_county_polling_shock_features(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize county polling shock features."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), COUNTY_POLLING_SHOCK_FEATURES_SCHEMA)

    projected = project_allowlist_columns(df, COUNTY_POLLING_SHOCK_FEATURES_ALLOWLIST, strict=True)
    out = projected.copy()
    out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["consolidation_shock_source"] = clean_opt_str(out["consolidation_shock_source"])

    for col in ("Year", "State_Abbr", "county_fips_2022"):
        if out[col].isna().any():
            raise ValueError(f"County shock features contain null required key values in {col!r}.")

    bad_sources = sorted(
        set(out["consolidation_shock_source"].dropna().tolist()) - VALID_CONSOLIDATION_SHOCK_SOURCES
    )
    if bad_sources:
        raise ValueError(
            f"Unsupported consolidation_shock_source value(s): {bad_sources!r}; "
            f"expected subset of {sorted(VALID_CONSOLIDATION_SHOCK_SOURCES)!r} or <NA>."
        )

    dup_mask = out.duplicated(subset=["Year", "county_fips_2022"], keep=False)
    if dup_mask.any():
        sample = out.loc[dup_mask, ["Year", "county_fips_2022"]].head(5).to_dict("records")
        raise ValueError(f"Duplicate (Year, county_fips_2022) keys in shock features: {sample}")

    out = out.sort_values(["Year", "county_fips_2022"], kind="mergesort").reset_index(drop=True)
    typed = apply_arrow_schema(out, COUNTY_POLLING_SHOCK_FEATURES_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="county_polling_shock_features",
    )
    return typed


def compact_ndjson_gz_ticks(
    tick_paths: Sequence[Path],
    *,
    out_parquet: Path | None = None,
    source_urls: Sequence[str] = (),
) -> pd.DataFrame:
    """Compact one or more immutable Worker `.ndjson.gz` tick bundles into canonical Parquet."""
    records: list[dict[str, Any]] = []
    for raw_path in sorted(Path(p) for p in tick_paths):
        if not raw_path.is_file():
            raise FileNotFoundError(f"Missing Worker tick bundle: {raw_path}")
        opener = gzip.open if raw_path.suffix == ".gz" else Path.open
        with opener(raw_path, "rt", encoding="utf-8") as fh:  # type: ignore[call-overload]
            for line_num, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                payload = json.loads(line)
                if not isinstance(payload, dict):
                    raise ValueError(
                        f"Expected JSON object on line {line_num} of {raw_path}, "
                        f"got {type(payload).__name__}."
                    )
                # Strict positive allowlist projection at ingest boundary.
                records.append({col: payload.get(col) for col in WAIT_TIMES_TELEMETRY_ALLOWLIST})

    df = pd.DataFrame(records, columns=list(WAIT_TIMES_TELEMETRY_ALLOWLIST))
    normalized = normalize_wait_times_telemetry(df)
    if out_parquet is not None:
        write_parquet_with_receipt(
            normalized,
            Path(out_parquet),
            source_urls=list(source_urls) or [str(Path(p).name) for p in tick_paths],
            entity_grain="public_facility",
            tier=CONNECTOR_TIER,
            extra_meta={
                "tick_file_count": len(tick_paths),
                "distinct_counties": int(normalized["county_fips_2022"].nunique())
                if not normalized.empty
                else 0,
            },
        )
    return normalized


def _assert_parquet_schema_matches(
    parquet_path: Path,
    expected_schema: pa.Schema,
    *,
    label: str,
) -> None:
    actual = pq.read_schema(parquet_path)
    expected_pairs = [(f.name, f.type) for f in expected_schema]
    actual_pairs = [(f.name, f.type) for f in actual]
    if actual_pairs != expected_pairs:
        raise ValueError(
            f"Arrow schema mismatch for {label} ({parquet_path.name}): "
            f"expected {expected_pairs[:6]}... ({len(expected_pairs)} cols), "
            f"got {actual_pairs[:6]}... ({len(actual_pairs)} cols)."
        )


def load_wait_times_telemetry(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed polling wait-time telemetry Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        POLLING_WAIT_TIMES_TELEMETRY_SCHEMA,
        label="polling_wait_times_telemetry",
    )
    df = pd.read_parquet(target)
    return normalize_wait_times_telemetry(df)


def load_county_polling_shock_features(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed county polling shock features Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        COUNTY_POLLING_SHOCK_FEATURES_SCHEMA,
        label="county_polling_shock_features",
    )
    df = pd.read_parquet(target)
    return normalize_county_polling_shock_features(df)


def summarize_telemetry_by_county(telemetry_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate live telemetry by `(county_fips_2022, state_abbr, wait_measurement_type)`.

    Continuous minute quantiles (`telemetry_wait_median_minutes`, `p90`, `max`) are computed
    strictly for ``wait_measurement_type == "continuous"`` rows so right-censored coded interval
    feeds (such as LA County's 6-bin coded domain censored at ``61 = >1 hour``) are never blindly
    pooled with continuous minute observations.
    """
    cols = [
        "county_fips_2022",
        "state_abbr",
        "wait_measurement_type",
        "observed_site_count",
        "wait_reporting_site_count",
        "people_reporting_site_count",
        "distinct_poll_ticks",
        "telemetry_wait_median_minutes",
        "telemetry_wait_p90_minutes",
        "telemetry_wait_max_minutes",
        "telemetry_people_max",
    ]
    if telemetry_df.empty:
        return pd.DataFrame(columns=cols)

    df = normalize_wait_times_telemetry(telemetry_df)
    rows: list[dict[str, Any]] = []
    for (fips, st, mtype), grp in df.groupby(
        ["county_fips_2022", "state_abbr", "wait_measurement_type"],
        sort=True,
    ):
        is_continuous = str(mtype) == "continuous"
        waits = (
            pd.to_numeric(grp["wait_minutes"], errors="coerce").dropna().to_numpy(dtype=float)
            if is_continuous
            else np.array([], dtype=float)
        )
        ppl = pd.to_numeric(grp["people_in_line"], errors="coerce").dropna().to_numpy(dtype=float)
        rows.append(
            {
                "county_fips_2022": str(fips),
                "state_abbr": str(st),
                "wait_measurement_type": str(mtype),
                "observed_site_count": int(grp["site_id"].nunique()),
                "wait_reporting_site_count": int(
                    grp.loc[grp["wait_minutes"].notna(), "site_id"].nunique()
                ),
                "people_reporting_site_count": int(
                    grp.loc[grp["people_in_line"].notna(), "site_id"].nunique()
                ),
                "distinct_poll_ticks": int(grp["polled_utc"].nunique()),
                "telemetry_wait_median_minutes": float(np.median(waits)) if waits.size else np.nan,
                "telemetry_wait_p90_minutes": (
                    float(np.percentile(waits, 90)) if waits.size else np.nan
                ),
                "telemetry_wait_max_minutes": float(np.max(waits)) if waits.size else np.nan,
                "telemetry_people_max": int(np.max(ppl)) if ppl.size else pd.NA,
            }
        )
    return pd.DataFrame(rows, columns=cols)


def run(
    data_dir: Path | None = None,
    *,
    telemetry_path: Path | None = None,
    shock_features_path: Path | None = None,
    tick_paths: Iterable[Path] | None = None,
    verify_receipt: bool = True,
) -> dict[str, Path]:
    """Ingest verified Tier C wait-time telemetry and shock features into `companions_local`."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    written: dict[str, Path] = {}

    if tick_paths is not None:
        ticks = list(tick_paths)
        out_path = cpaths.external_dir / WAIT_TIMES_TELEMETRY_PARQUET_NAME
        compact_ndjson_gz_ticks(ticks, out_parquet=out_path)
        written["polling_wait_times_telemetry"] = out_path
        logger.info(f"Compacted {len(ticks)} Worker tick bundle(s) -> {out_path}")
    elif telemetry_path is not None:
        src = Path(telemetry_path)
        df_tel = load_wait_times_telemetry(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / WAIT_TIMES_TELEMETRY_PARQUET_NAME
        write_parquet_with_receipt(
            df_tel,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="public_facility",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["polling_wait_times_telemetry"] = out_path

    if shock_features_path is not None:
        src = Path(shock_features_path)
        df_shocks = load_county_polling_shock_features(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME
        write_parquet_with_receipt(
            df_shocks,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="voter_aggregate",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["county_polling_shock_features"] = out_path

    return written
