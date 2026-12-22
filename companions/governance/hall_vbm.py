"""Tier A connector for Thompson, Wu, Yoder, & Hall (2020) Universal VBM replication panel.

Ingests from ``https://github.com/andybhall/vbm-replication-extension`` with a
strict **P0 provenance gate**:

- **Default (peer-reviewed only, ``include_unverified_extension=False``):**
  Reads ONLY the peer-reviewed 1996-2018 Stata replication dataset
  ``original/data/modified/analysis.dta`` (134 columns, natively via
  ``pandas.read_stata`` with zero ``pyreadstat`` dependency), plus
  ``data/extension/california_vbm_adoption.csv`` and
  ``data/extension/cvap_2018_2022.csv`` (used as the verified
  ``(State_Abbr, county) -> county_fips_2022`` crosswalk across all 126 CA, UT,
  and WA counties). Every row is tagged
  ``provenance_tier = "peer_reviewed_1996_2018"``.
- **Opt-in AI extension (``include_unverified_extension=True``):**
  Upstream README warns that ``data/processed/analysis_extended.csv``
  (2020-2024) was AI-generated with limited supervision, lacks ``county_fips``,
  has 0% non-null ``vbm_share``/``share_votes_dem`` in 2020-2024, and misses
  2022 ``turnout_share``. It is NEVER fetched or loaded unless the caller
  explicitly passes ``include_unverified_extension=True``; appended extension
  rows are tagged ``provenance_tier = "unverified_ai_extension"``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
import re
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
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar, is_exact_int_array

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "governance/hall_vbm"

HALL_VBM_RAW_BASE: str = (
    "https://raw.githubusercontent.com/andybhall/vbm-replication-extension/main"
)
ANALYSIS_DTA_URL: str = f"{HALL_VBM_RAW_BASE}/original/data/modified/analysis.dta"
CA_VBM_ADOPTION_URL: str = f"{HALL_VBM_RAW_BASE}/data/extension/california_vbm_adoption.csv"
CVAP_CROSSWALK_URL: str = f"{HALL_VBM_RAW_BASE}/data/extension/cvap_2018_2022.csv"
ANALYSIS_EXTENDED_URL: str = f"{HALL_VBM_RAW_BASE}/data/processed/analysis_extended.csv"

PROVENANCE_PEER_REVIEWED: str = "peer_reviewed_1996_2018"
PROVENANCE_UNVERIFIED_EXT: str = "unverified_ai_extension"

CA_ADOPTION_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("vca_first_year", pa.int64()),
        ("source", pa.string()),
        ("verified", pa.string()),
        ("notes", pa.string()),
    ]
)

CVAP_CROSSWALK_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("cvap_2018_2022", pa.int64()),
        ("cvap_moe_2018_2022", pa.int64()),
    ]
)

HALL_VBM_PANEL_CORE_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("provenance_tier", pa.string()),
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

_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_county_2022 (5-digit Census 2022+ county/equivalent FIPS)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "hall_vbm_panel": DatasetSpec(
        dataset_id="governance_hall_vbm_panel",
        table_name="hall_vbm_panel",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        caveats=(
            "P0 provenance gate: defaults strictly to peer-reviewed 1996-2018 Stata replication "
            "data (provenance_tier='peer_reviewed_1996_2018'); AI-generated 2020-2024 extension "
            "rows are only appended when include_unverified_extension=True.",
            "Covers CA, UT, and WA county elections (both primary and general elections per year).",
        ),
        description=(
            "Thompson, Wu, Yoder, & Hall (2020) Universal Vote-by-Mail (VBM) county-election "
            "replication panel with strict provenance_tier tagging."
        ),
        physical_name="hall_vbm_panel.parquet",
        tags=("governance", "hall-vbm", "vbm", "replication"),
    ),
    "hall_ca_vbm_adoption": DatasetSpec(
        dataset_id="governance_hall_ca_vbm_adoption",
        table_name="hall_ca_vbm_adoption",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        concept_tags={"vca_first_year": "election-year"},
        caveats=(
            "California Voter's Choice Act (VCA) county adoption schedule (58 CA counties); "
            "vca_first_year is null for non-VCA counties.",
        ),
        description=(
            "California county Voter's Choice Act (VCA) universal VBM adoption schedule keyed by "
            "5-digit county_fips_2022."
        ),
        physical_name="hall_ca_vbm_adoption.parquet",
        tags=("governance", "hall-vbm", "california", "vca"),
    ),
    "hall_cvap_crosswalk": DatasetSpec(
        dataset_id="governance_hall_cvap_crosswalk",
        table_name="hall_cvap_crosswalk",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        concept_tags={"cvap_2018_2022": "cvap-adult-citizen"},
        caveats=(
            "Verified county-name to 5-digit county_fips_2022 crosswalk and ACS 2018-2022 CVAP "
            "reference for CA, UT, and WA (126 counties).",
        ),
        description=(
            "Hall VBM county-name to county_fips_2022 crosswalk and 2018-2022 CVAP table for "
            "CA, UT, and WA."
        ),
        physical_name="hall_cvap_crosswalk.parquet",
        tags=("governance", "hall-vbm", "cvap", "crosswalk"),
    ),
}

_PANEL_INT_COLS: frozenset[str] = frozenset(
    {
        "Year",
        "treat",
        "vca18",
        "vca20",
        "vca_eligible18",
        "vca_eligible20",
        "all_mail2006",
        "ut_all_mail_year",
        "switch_year",
        "prim",
        "pres",
        "county_id",
        "state_year_id",
        "election_id",
        "county_type_id",
        "year2",
        "year3",
    }
)


@dataclass(frozen=True)
class HallVbmBuildResult:
    """Outputs and provenance receipts produced by `build_hall_vbm`."""

    paths: CompanionPaths
    panel_parquet: Path
    panel_receipt: Path
    ca_adoption_parquet: Path
    ca_adoption_receipt: Path
    cvap_crosswalk_parquet: Path
    cvap_crosswalk_receipt: Path
    include_unverified_extension: bool
    row_counts: dict[str, int]
    provenance_tier_counts: dict[str, int]


def _county_key(name: object) -> str | None:
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        return None
    norm = re.sub(r"\s+", " ", cleaned).strip().lower()
    if norm.endswith(" county"):
        norm = norm[: -len(" county")].strip()
    return norm or None


def _coerce_nullable_int(series: pd.Series) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        num = num.where(num == np.trunc(num), np.nan)
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def parse_cvap_crosswalk(csv_path: Path) -> pd.DataFrame:
    """Parse `cvap_2018_2022.csv` as the verified `(State_Abbr, county) -> county_fips_2022` map."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    required = {"state", "county", "county_fips"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Hall VBM CVAP crosswalk {csv_path} missing column(s): {missing}.")

    df = pd.DataFrame(
        {
            "State_Abbr": normalize_state_abbr(raw["state"]),
            "county_fips_2022": normalize_county_fips(raw["county_fips"]),
            "county": clean_opt_str(raw["county"]),
            "cvap_2018_2022": (
                _coerce_nullable_int(raw["cvap"])
                if "cvap" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64()))
            ),
            "cvap_moe_2018_2022": (
                _coerce_nullable_int(raw["cvap_moe"])
                if "cvap_moe" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64()))
            ),
        }
    )
    out = apply_arrow_schema(df, CVAP_CROSSWALK_SCHEMA).reset_index(drop=True)
    if out["county_fips_2022"].isna().any():
        raise ValueError(f"Hall VBM CVAP crosswalk {csv_path} contains null county_fips_2022.")
    return out


def build_county_fips_lookup(cvap_df: pd.DataFrame) -> dict[tuple[str, str], str]:
    """Build `(State_Abbr, normalized_county) -> county_fips_2022` map from CVAP crosswalk."""
    lookup: dict[tuple[str, str], str] = {}
    for row in cvap_df.itertuples(index=False):
        st = clean_opt_str_scalar(row.State_Abbr)
        cty = _county_key(row.county)
        fips = clean_opt_str_scalar(row.county_fips_2022)
        if not (st and cty and fips):
            continue
        key = (st.upper(), cty)
        if key in lookup and lookup[key] != fips:
            raise ValueError(
                f"Ambiguous county crosswalk mapping for {key}: {lookup[key]} vs {fips}."
            )
        lookup[key] = fips
    return lookup


def _attach_county_fips(
    df: pd.DataFrame,
    lookup: Mapping[tuple[str, str], str],
    *,
    context: str,
    strict: bool = True,
) -> pd.Series:
    """Attach 5-digit `county_fips_2022` using `(State_Abbr, county)` lookup."""
    fips_out: list[str | None] = []
    unmatched: set[tuple[str, str]] = set()
    for st, cty in zip(df["State_Abbr"].tolist(), df["county"].tolist()):
        st_clean = clean_opt_str_scalar(st)
        cty_clean = _county_key(cty)
        if not st_clean or not cty_clean:
            fips_out.append(None)
            continue
        key = (st_clean.upper(), cty_clean)
        hit = lookup.get(key)
        if hit is None:
            unmatched.add(key)
        fips_out.append(hit)
    if strict and unmatched:
        sample = sorted(unmatched)[:10]
        raise ValueError(
            f"{context}: failed to map {len(unmatched)} (State_Abbr, county) pair(s) to "
            f"county_fips_2022: {sample}"
        )
    return pd.Series(fips_out, index=df.index, dtype=pd.ArrowDtype(pa.string()))


def parse_california_vbm_adoption(
    csv_path: Path,
    *,
    county_lookup: Mapping[tuple[str, str], str],
) -> pd.DataFrame:
    """Parse `california_vbm_adoption.csv` and join 5-digit CA `county_fips_2022`."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    if "county" not in raw.columns:
        raise ValueError(f"California VBM adoption CSV {csv_path} missing 'county' column.")

    n = len(raw)
    df = pd.DataFrame(
        {
            "State_Abbr": pd.Series(["CA"] * n, index=raw.index, dtype=pd.ArrowDtype(pa.string())),
            "county": clean_opt_str(raw["county"]),
            "vca_first_year": (
                _coerce_nullable_int(raw["vca_first_year"])
                if "vca_first_year" in raw.columns
                else pd.Series([pd.NA] * n, dtype=pd.ArrowDtype(pa.int64()))
            ),
            "source": (
                clean_opt_str(raw["source"])
                if "source" in raw.columns
                else pd.Series([pd.NA] * n, dtype=pd.ArrowDtype(pa.string()))
            ),
            "verified": (
                clean_opt_str(raw["verified"])
                if "verified" in raw.columns
                else pd.Series([pd.NA] * n, dtype=pd.ArrowDtype(pa.string()))
            ),
            "notes": (
                clean_opt_str(raw["notes"])
                if "notes" in raw.columns
                else pd.Series([pd.NA] * n, dtype=pd.ArrowDtype(pa.string()))
            ),
        }
    )
    df["county_fips_2022"] = _attach_county_fips(
        df, county_lookup, context=f"california_vbm_adoption ({csv_path})", strict=True
    )
    return apply_arrow_schema(df, CA_ADOPTION_SCHEMA).reset_index(drop=True)


def parse_peer_reviewed_analysis_dta(
    dta_path: Path,
    *,
    county_lookup: Mapping[tuple[str, str], str],
) -> pd.DataFrame:
    """Parse peer-reviewed `original/data/modified/analysis.dta` via native `pandas.read_stata`."""
    raw = pd.read_stata(Path(dta_path), convert_categoricals=False)
    raw.columns = [str(c).strip() for c in raw.columns]

    required = {"state", "county", "year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Hall VBM Stata file {dta_path} missing required column(s): {missing}.")

    out = raw.copy()
    out["State_Abbr"] = normalize_state_abbr(out["state"])
    out["Year"] = _coerce_nullable_int(out["year"])
    out["county"] = clean_opt_str(out["county"])
    out["county_fips_2022"] = _attach_county_fips(
        out, county_lookup, context=f"analysis.dta ({dta_path})", strict=True
    )
    out["provenance_tier"] = pd.Series(
        [PROVENANCE_PEER_REVIEWED] * len(out),
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    out = out.drop(columns=["state", "year"])

    for col in list(out.columns):
        if col in {"State_Abbr", "Year", "county", "county_fips_2022", "provenance_tier"}:
            continue
        if col in _PANEL_INT_COLS:
            out[col] = _coerce_nullable_int(out[col])
        elif pd.api.types.is_numeric_dtype(out[col].dtype):
            out[col] = (
                pd.to_numeric(out[col], errors="coerce")
                .astype("Float64")
                .astype(pd.ArrowDtype(pa.float64()))
            )
        else:
            out[col] = clean_opt_str(out[col])

    lead = ["Year", "State_Abbr", "county_fips_2022", "county", "provenance_tier"]
    rest = [c for c in out.columns if c not in lead]
    return out.loc[:, lead + rest].reset_index(drop=True)


def parse_unverified_extension_csv(
    csv_path: Path,
    *,
    county_lookup: Mapping[tuple[str, str], str],
    peer_reviewed_dtypes: Mapping[str, Any],
) -> pd.DataFrame:
    """Parse ONLY the 2020-2024 extension rows of `analysis_extended.csv` with explicit warning."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    required = {"state", "county", "year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Hall VBM extension CSV {csv_path} missing column(s): {missing}.")

    # Keep only extension rows (do NOT duplicate peer-reviewed 1996-2018 rows)
    if "extension" in raw.columns:
        ext_flag = pd.to_numeric(raw["extension"], errors="coerce").fillna(0)
        ext = raw[ext_flag == 1].copy()
    else:
        ext = raw[pd.to_numeric(raw["year"], errors="coerce") > 2018].copy()

    if ext.empty:
        return pd.DataFrame(
            {col: pd.Series([], dtype=dtype) for col, dtype in peer_reviewed_dtypes.items()}
        )

    ext["State_Abbr"] = normalize_state_abbr(ext["state"])
    ext["Year"] = _coerce_nullable_int(ext["year"])
    ext["county"] = clean_opt_str(ext["county"])
    ext["county_fips_2022"] = _attach_county_fips(
        ext, county_lookup, context=f"analysis_extended.csv ({csv_path})", strict=False
    )
    ext["provenance_tier"] = pd.Series(
        [PROVENANCE_UNVERIFIED_EXT] * len(ext),
        index=ext.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    ext = ext.drop(columns=[c for c in ("state", "year", "extension") if c in ext.columns])

    # Align strictly to peer-reviewed column set and dtypes
    aligned_cols: dict[str, Any] = {}
    for col, target_dtype in peer_reviewed_dtypes.items():
        if col in ext.columns:
            if col in {"State_Abbr", "Year", "county", "county_fips_2022", "provenance_tier"}:
                aligned_cols[col] = ext[col]
            elif isinstance(target_dtype, pd.ArrowDtype) and pa.types.is_integer(
                target_dtype.pyarrow_dtype
            ):
                aligned_cols[col] = _coerce_nullable_int(ext[col])
            elif isinstance(target_dtype, pd.ArrowDtype) and pa.types.is_string(
                target_dtype.pyarrow_dtype
            ):
                aligned_cols[col] = clean_opt_str(ext[col])
            else:
                aligned_cols[col] = (
                    pd.to_numeric(ext[col], errors="coerce")
                    .astype("Float64")
                    .astype(pd.ArrowDtype(pa.float64()))
                )
        else:
            aligned_cols[col] = pd.Series([pd.NA] * len(ext), index=ext.index, dtype=target_dtype)
    return pd.DataFrame(aligned_cols, index=ext.index).reset_index(drop=True)


def build_hall_vbm(
    data_dir: Path | None = None,
    *,
    include_unverified_extension: bool = False,
    analysis_dta_url: str = ANALYSIS_DTA_URL,
    ca_adoption_url: str = CA_VBM_ADOPTION_URL,
    cvap_crosswalk_url: str = CVAP_CROSSWALK_URL,
    analysis_extended_url: str = ANALYSIS_EXTENDED_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> HallVbmBuildResult:
    """Download, crosswalk, provenance-tag, and write receipt-backed Parquet outputs."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport

    dta_raw, dta_sha = fetch_with_content_guard(
        analysis_dta_url,
        paths.raw_dir / "analysis.dta",
        tier=TIER,
        expected_kind="binary",
        transport=eff_transport,
        offline=offline,
        label="Hall VBM peer-reviewed analysis.dta",
    )
    ca_raw, ca_sha = fetch_with_content_guard(
        ca_adoption_url,
        paths.raw_dir / "california_vbm_adoption.csv",
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="Hall VBM california_vbm_adoption.csv",
    )
    cvap_raw, cvap_sha = fetch_with_content_guard(
        cvap_crosswalk_url,
        paths.raw_dir / "cvap_2018_2022.csv",
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="Hall VBM cvap_2018_2022.csv",
    )

    cvap_df = parse_cvap_crosswalk(cvap_raw)
    county_lookup = build_county_fips_lookup(cvap_df)
    ca_df = parse_california_vbm_adoption(ca_raw, county_lookup=county_lookup)
    peer_df = parse_peer_reviewed_analysis_dta(dta_raw, county_lookup=county_lookup)

    panel_source_urls = [analysis_dta_url, cvap_crosswalk_url]
    panel_raw_shas: dict[str, str] = {
        "analysis.dta": dta_sha,
        "cvap_2018_2022.csv": cvap_sha,
    }

    if include_unverified_extension:
        logger.warning(
            "include_unverified_extension=True enabled for Hall VBM: appending AI-generated "
            "2020-2024 extension rows tagged provenance_tier='unverified_ai_extension' "
            "(upstream warns 0% non-null vbm_share/share_votes_dem in 2020-2024 and missing "
            "2022 turnout_share)."
        )
        ext_raw, ext_sha = fetch_with_content_guard(
            analysis_extended_url,
            paths.raw_dir / "analysis_extended.csv",
            tier=TIER,
            expected_kind="csv",
            transport=eff_transport,
            offline=offline,
            label="Hall VBM analysis_extended.csv (unverified AI extension)",
        )
        ext_df = parse_unverified_extension_csv(
            ext_raw,
            county_lookup=county_lookup,
            peer_reviewed_dtypes={col: peer_df[col].dtype for col in peer_df.columns},
        )
        panel_df = pd.concat([peer_df, ext_df], ignore_index=True)
        panel_source_urls.append(analysis_extended_url)
        panel_raw_shas["analysis_extended.csv"] = ext_sha
    else:
        panel_df = peer_df

    tier_counts = {
        str(k): int(v) for k, v in panel_df["provenance_tier"].value_counts(dropna=False).items()
    }

    panel_pq, panel_rec = write_parquet_with_receipt(
        panel_df,
        paths.external_dir / "hall_vbm_panel.parquet",
        source_urls=panel_source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=panel_raw_shas,
        extra_meta={
            "include_unverified_extension": include_unverified_extension,
            "provenance_tier_counts": tier_counts,
        },
    )
    ca_pq, ca_rec = write_parquet_with_receipt(
        ca_df,
        paths.external_dir / "hall_ca_vbm_adoption.parquet",
        source_urls=[ca_adoption_url, cvap_crosswalk_url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={
            "california_vbm_adoption.csv": ca_sha,
            "cvap_2018_2022.csv": cvap_sha,
        },
    )
    cvap_pq, cvap_rec = write_parquet_with_receipt(
        cvap_df,
        paths.external_dir / "hall_cvap_crosswalk.parquet",
        source_urls=[cvap_crosswalk_url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"cvap_2018_2022.csv": cvap_sha},
    )

    row_counts = {
        "panel": len(panel_df),
        "ca_adoption": len(ca_df),
        "cvap_crosswalk": len(cvap_df),
    }
    logger.success(f"Built Hall VBM governance artifacts: {row_counts} (provenance={tier_counts})")
    return HallVbmBuildResult(
        paths=paths,
        panel_parquet=panel_pq,
        panel_receipt=panel_rec,
        ca_adoption_parquet=ca_pq,
        ca_adoption_receipt=ca_rec,
        cvap_crosswalk_parquet=cvap_pq,
        cvap_crosswalk_receipt=cvap_rec,
        include_unverified_extension=include_unverified_extension,
        row_counts=row_counts,
        provenance_tier_counts=tier_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Andy Hall Universal VBM peer-reviewed replication panel."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--include-unverified-extension",
        action="store_true",
        help="Opt-in: append AI-generated 2020-2024 analysis_extended.csv rows (default: False).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_hall_vbm(
        args.data_dir,
        include_unverified_extension=args.include_unverified_extension,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
