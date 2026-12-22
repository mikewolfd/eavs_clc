"""UF Election Lab VEP/VAP general-election turnout benchmark connector (1980-2024).

Tier A zero-key connector covering historical state-level Voting-Eligible Population (VEP)
and Voting-Age Population (VAP) turnout datasets published by the University of Florida
Election Lab (Prof. Michael McDonald):

- ``Turnout_1980_2022_v1.2.csv`` (1980-2022 even-year federal general elections)
- ``Turnout_2024G_v0.4.csv`` (2024 general election)

Handles empirically verified real-file quirks:
- ``Turnout_2024G_v0.4.csv`` omits the ``YEAR`` column (injected as ``2024``) and leaves
  the 4th column header blank (``,,``), containing turnout source URLs.
- ``Turnout_1980_2022_v1.2.csv`` places source URLs inside ``VOTE_FOR_HIGHEST_OFFICE`` for
  2022 rows (while 1980-2018 rows store integer vote totals); URL values are routed to
  ``source_url`` instead of failing integer parsing.
- Footnote asterisks (e.g., ``Montana*``, ``Pennsylvania*``, or ``MT*``) are stripped before
  state normalization, and national ``United States`` / ``US`` rows are excluded.
- Comma-formatted integers and ``%``-formatted rate strings are converted to nullable Arrow
  ``int64`` counts and decimal ``float64`` proportions in ``[0, 1]``.
- Enforces exact 51-jurisdiction coverage (50 states + DC) per election cycle by default.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.fips import EAVS_STATE_ABBRS, TERRITORY_ABBRS
from eavs.io import apply_arrow_schema, file_sha256, normalize_year_state_keys

CONNECTOR_NAME: str = "benchmarks_turnout_uf_vep"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/uf_vep"

UF_VEP_HIST_FILENAME: str = "Turnout_1980_2022_v1.2.csv"
UF_VEP_2024_FILENAME: str = "Turnout_2024G_v0.4.csv"

UF_VEP_HIST_URL: str = (
    f"https://election.lab.ufl.edu/data-downloads/turnoutdata/{UF_VEP_HIST_FILENAME}"
)
UF_VEP_2024_URL: str = (
    f"https://election.lab.ufl.edu/data-downloads/turnoutdata/{UF_VEP_2024_FILENAME}"
)

UF_VEP_URLS: dict[str, str] = {
    "historical_1980_2022": UF_VEP_HIST_URL,
    "general_2024": UF_VEP_2024_URL,
}

US_50_PLUS_DC: frozenset[str] = EAVS_STATE_ABBRS - TERRITORY_ABBRS

_NULL_TOKENS: frozenset[str] = frozenset({"", "na", "n/a", "nan", "none", "null", "tbd", "-", "."})
_NATIONAL_STATE_NAMES: frozenset[str] = frozenset({"UNITED STATES", "US", "U.S.", "NATIONAL"})

UF_VEP_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_name", pa.string()),
        ("total_ballots_counted", pa.int64()),
        ("highest_office_votes", pa.int64()),
        ("vap", pa.int64()),
        ("noncitizen_pct", pa.float64()),
        ("ineligible_prison", pa.int64()),
        ("ineligible_probation", pa.float64()),
        ("ineligible_parole", pa.int64()),
        ("ineligible_felons_total", pa.int64()),
        ("eligible_overseas", pa.int64()),
        ("vep", pa.int64()),
        ("vep_turnout_rate", pa.float64()),
        ("vap_turnout_rate", pa.float64()),
        ("source_url", pa.string()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "uf_vep_turnout": DatasetSpec(
        dataset_id="benchmarks_uf_vep_turnout",
        table_name="uf_vep_turnout",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (50 U.S. states + DC per federal cycle)."
                ),
            ),
        ),
        concept_tags={"vep": "uf-vep"},
        caveats=(
            "Covers 50 U.S. states + DC (51 jurisdictions) per even-year federal general election "
            "cycle (1980-2024); excludes U.S. territories and national 'United States' totals.",
            "VEP adjusts VAP for non-citizens, ineligible felons, and eligible overseas citizens.",
        ),
        description=(
            "University of Florida Election Lab Voting-Eligible Population (VEP) and VAP "
            "general-election turnout benchmark panel (1980-2024)."
        ),
        physical_name="uf_vep_turnout.parquet",
        tags=("benchmarks", "uf-vep", "turnout", "vep"),
    ),
}


def _strip_footnote(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().rstrip("*").strip()
    return None if text.lower() in _NULL_TOKENS else text


def _is_url(text: str | None) -> bool:
    if not text:
        return False
    low = text.strip().lower()
    return low.startswith("http://") or low.startswith("https://")


def _parse_int_scalar(value: object, *, field_name: str) -> int | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().replace(",", "").replace(" ", "")
    if text.lower() in _NULL_TOKENS:
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        fval = float(text)
    except ValueError as exc:
        raise ValueError(f"Unable to parse integer for {field_name}: {value!r}") from exc
    if fval != int(fval):
        raise ValueError(f"Non-integer numeric value for {field_name}: {value!r}")
    return int(fval)


def _parse_float_scalar(value: object, *, field_name: str) -> float | None:
    """Parse a comma-formatted numeric estimate that may legitimately carry fractional digits."""
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().replace(",", "").replace(" ", "")
    if text.lower() in _NULL_TOKENS:
        return None
    try:
        return float(text)
    except ValueError as exc:
        raise ValueError(f"Unable to parse numeric value for {field_name}: {value!r}") from exc


def _parse_rate_scalar(value: object, *, field_name: str) -> float | None:
    if value is None or pd.isna(value):
        return None
    raw = str(value).strip()
    if raw.lower() in _NULL_TOKENS:
        return None
    has_pct = raw.endswith("%")
    cleaned = raw.rstrip("%").replace(",", "").strip()
    if cleaned.lower() in _NULL_TOKENS:
        return None
    try:
        fval = float(cleaned)
    except ValueError as exc:
        raise ValueError(f"Unable to parse rate for {field_name}: {value!r}") from exc
    if has_pct or abs(fval) > 1.5:
        return fval / 100.0
    return fval


def _clean_single_uf_csv(
    csv_path: Path,
    *,
    default_year: int | None = None,
) -> pd.DataFrame:
    """Parse one UF Election Lab CSV (historical or 2024G) into normalized rows."""
    path = Path(csv_path)
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), UF_VEP_SCHEMA)

    # Normalize column headers, mapping only the blank 4th column to SOURCE.
    col_map: dict[str, str] = {}
    source_col: str | None = None
    for idx, col in enumerate(raw.columns):
        text = str(col).strip()
        upper = text.upper()
        if not text or upper.startswith("UNNAMED:"):
            if idx == 3:
                source_col = "__UF_BLANK_SOURCE__"
                col_map[col] = source_col
            else:
                col_map[col] = f"__UF_BLANK_{idx}__"
        else:
            col_map[col] = upper
            if upper == "SOURCE":
                source_col = "SOURCE"
    df = raw.rename(columns=col_map)

    if "STATE_ABV" not in df.columns:
        raise ValueError(f"UF VEP CSV {path} missing required column 'STATE_ABV'.")
    if "YEAR" not in df.columns:
        if default_year is None:
            raise ValueError(
                f"UF VEP CSV {path} missing 'YEAR' column and no default_year was supplied."
            )
        df["YEAR"] = str(int(default_year))

    records: list[dict[str, object]] = []
    for row in df.to_dict("records"):
        raw_state = _strip_footnote(row.get("STATE"))
        raw_abv = _strip_footnote(row.get("STATE_ABV"))
        abv_up = raw_abv.upper() if raw_abv else None
        state_up = raw_state.upper() if raw_state else None

        # Drop United States / US national aggregate rows (and empty trailing rows).
        if abv_up == "US" or state_up in _NATIONAL_STATE_NAMES:
            continue
        if abv_up is None:
            if raw_state is None:
                continue
            raise ValueError(
                f"Non-national row missing STATE_ABV in {path}: STATE={row.get('STATE')!r}"
            )

        year_val = _parse_int_scalar(row.get("YEAR"), field_name="YEAR")
        if year_val is None:
            raise ValueError(f"Missing YEAR for state {abv_up!r} in {path}.")

        # Extract source URL from blank 4th column / SOURCE or from 2022 VOTE_FOR_HIGHEST_OFFICE.
        source_url: str | None = None
        if source_col is not None:
            cand_src = _strip_footnote(row.get(source_col))
            if cand_src:
                source_url = cand_src

        raw_highest = row.get("VOTE_FOR_HIGHEST_OFFICE")
        raw_highest_str = _strip_footnote(raw_highest)
        highest_votes: int | None = None
        if _is_url(raw_highest_str):
            if source_url is None:
                source_url = raw_highest_str
        else:
            highest_votes = _parse_int_scalar(raw_highest, field_name="VOTE_FOR_HIGHEST_OFFICE")

        records.append(
            {
                "Year": year_val,
                "State_Abbr": abv_up,
                "state_name": raw_state,
                "total_ballots_counted": _parse_int_scalar(
                    row.get("TOTAL_BALLOTS_COUNTED"), field_name="TOTAL_BALLOTS_COUNTED"
                ),
                "highest_office_votes": highest_votes,
                "vap": _parse_int_scalar(row.get("VAP"), field_name="VAP"),
                "noncitizen_pct": _parse_rate_scalar(
                    row.get("NONCITIZEN_PCT"), field_name="NONCITIZEN_PCT"
                ),
                "ineligible_prison": _parse_int_scalar(
                    row.get("INELIGIBLE_PRISON"), field_name="INELIGIBLE_PRISON"
                ),
                "ineligible_probation": _parse_float_scalar(
                    row.get("INELIGIBLE_PROBATION"), field_name="INELIGIBLE_PROBATION"
                ),
                "ineligible_parole": _parse_int_scalar(
                    row.get("INELIGIBLE_PAROLE"), field_name="INELIGIBLE_PAROLE"
                ),
                "ineligible_felons_total": _parse_int_scalar(
                    row.get("INELIGIBLE_FELONS_TOTAL"), field_name="INELIGIBLE_FELONS_TOTAL"
                ),
                "eligible_overseas": _parse_int_scalar(
                    row.get("ELIGIBLE_OVERSEAS"), field_name="ELIGIBLE_OVERSEAS"
                ),
                "vep": _parse_int_scalar(row.get("VEP"), field_name="VEP"),
                "vep_turnout_rate": _parse_rate_scalar(
                    row.get("VEP_TURNOUT_RATE"), field_name="VEP_TURNOUT_RATE"
                ),
                "vap_turnout_rate": _parse_rate_scalar(
                    row.get("VAP_TURNOUT_RATE"), field_name="VAP_TURNOUT_RATE"
                ),
                "source_url": source_url,
                "source_file": path.name,
            }
        )

    out = apply_arrow_schema(pd.DataFrame(records), UF_VEP_SCHEMA)
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    return out


def download_uf_vep(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    urls: Mapping[str, str] | None = None,
) -> dict[str, Path]:
    """Download UF Election Lab historical (1980-2022) and 2024G turnout CSVs to raw_dir."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_urls = dict(UF_VEP_URLS if urls is None else urls)
    filenames = {
        "historical_1980_2022": UF_VEP_HIST_FILENAME,
        "general_2024": UF_VEP_2024_FILENAME,
    }
    downloaded: dict[str, Path] = {}
    for key, url in active_urls.items():
        fname = filenames.get(key, f"{key}.csv")
        dest = cpaths.raw_dir / fname
        path, _ = fetch_with_content_guard(
            url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            offline=offline,
            label=f"UF Election Lab VEP ({key})",
        )
        downloaded[key] = path
    return downloaded


def clean_uf_vep(
    historical_path: Path | None = None,
    general_2024_path: Path | None = None,
    *,
    validate_complete_cycles: bool = True,
) -> pd.DataFrame:
    """Clean and combine UF Election Lab 1980-2022 and 2024G CSVs into a validated panel."""
    frames: list[pd.DataFrame] = []
    if historical_path is not None:
        frames.append(_clean_single_uf_csv(Path(historical_path), default_year=None))
    if general_2024_path is not None:
        frames.append(_clean_single_uf_csv(Path(general_2024_path), default_year=2024))
    if not frames:
        raise ValueError(
            "clean_uf_vep requires at least one of historical_path or general_2024_path."
        )

    combined = pd.concat(frames, ignore_index=True)
    if combined.empty:
        return apply_arrow_schema(pd.DataFrame(), UF_VEP_SCHEMA)

    # Prefer later-supplied file (2024G) if an overlapping cycle appears in both files.
    combined = combined.drop_duplicates(subset=["Year", "State_Abbr"], keep="last")
    combined["State_Abbr"] = normalize_state_abbr(combined["State_Abbr"])

    invalid_states = sorted(set(combined["State_Abbr"].dropna().tolist()) - US_50_PLUS_DC)
    if invalid_states:
        raise ValueError(
            f"UF VEP table contains unexpected non-(50 states + DC) State_Abbr: {invalid_states}"
        )

    combined = normalize_year_state_keys(combined, context="UF VEP turnout", require_unique=True)

    if validate_complete_cycles:
        for yr, grp in combined.groupby("Year", sort=True):
            present = set(grp["State_Abbr"].tolist())
            if len(grp) != 51 or present != US_50_PLUS_DC:
                missing = sorted(US_50_PLUS_DC - present)
                extra = sorted(present - US_50_PLUS_DC)
                raise ValueError(
                    f"UF VEP cycle {int(yr)} failed 51-jurisdiction check: "
                    f"count={len(grp)}, missing={missing}, extra={extra}."
                )

    combined = combined.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(combined, UF_VEP_SCHEMA)


def run_uf_vep(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    urls: Mapping[str, str] | None = None,
    validate_complete_cycles: bool = True,
) -> dict[str, Path]:
    """Download, clean, validate, and write UF Election Lab VEP turnout Parquet + receipt."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_urls = dict(UF_VEP_URLS if urls is None else urls)
    raw_files = download_uf_vep(
        cpaths.data_dir,
        offline=offline,
        transport=transport,
        urls=active_urls,
    )
    cleaned = clean_uf_vep(
        historical_path=raw_files.get("historical_1980_2022"),
        general_2024_path=raw_files.get("general_2024"),
        validate_complete_cycles=validate_complete_cycles,
    )
    raw_hashes = {k: file_sha256(p) for k, p in sorted(raw_files.items())}
    out_pq = cpaths.external_dir / "uf_vep_turnout.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        cleaned,
        out_pq,
        source_urls=[active_urls[k] for k in sorted(active_urls)],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "cycles": sorted(int(y) for y in cleaned["Year"].dropna().unique().tolist()),
        },
    )
    logger.success(f"UF VEP turnout written: {pq_path} ({len(cleaned)} rows)")
    return {"parquet": pq_path, "receipt": rec_path}


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "UF_VEP_2024_URL",
    "UF_VEP_HIST_URL",
    "UF_VEP_SCHEMA",
    "UF_VEP_URLS",
    "clean_uf_vep",
    "download_uf_vep",
    "run_uf_vep",
]
