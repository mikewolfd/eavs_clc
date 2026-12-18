"""Zero-key prior-year 1-year ACS State CVAP (Table B29001) acquisition and builder.

Fetches U.S. Census Bureau 1-year ACS Summary File Table B29001 (Citizen, Voting-Age Population
by Age, Total) directly from ``www2.census.gov`` without an API key, pairing each biennial EAVS
election cycle with its prior-year 1-year ACS vintage:

- 2020 EAVS -> 2019 1-year ACS (per-state Sequence 0178 zip + geography CSV across 52 states)
- 2022 EAVS -> 2021 1-year ACS (table-based Summary File ``acsdt1y2021-b29001.dat``)
- 2024 EAVS -> 2023 1-year ACS (table-based Summary File ``acsdt1y2023-b29001.dat``)
- 2026 EAVS -> 2025 1-year ACS (table-based Summary File ``acsdt1y2025-b29001.dat``)

Methodological notes and caveats:
1. **CVAP vs. Voting-Eligible Population (VEP) gap (McDonald 2002; Fowler & Southern 2025):**
   ACS 1-year CVAP counts adult U.S. citizens residing in the 50 states, DC, and Puerto Rico.
   Unlike VEP, CVAP *includes* citizens disenfranchised under state felony or mental-incompetence
   laws and *excludes* eligible U.S. citizens residing overseas (UOCAVA). Consequently,
   ``turnout_rate_cvap`` and ``registration_rate`` are systematically lower than VEP-denominated
   rates in states with higher felony disenfranchisement and should be interpreted alongside
   registered-voter turnout (``turnout_rate`` and ``turnout_rate_regist_actv``; Nyhan et al. 2017).
2. **90% Margin of Error (``cvap_moe``) interpretation:**
   Census publishes ``B29001_001M`` as the 90% confidence-interval half-width (``1.645 * SE``).
   The interval ``[cvap_est - cvap_moe, cvap_est + cvap_moe]`` is a 90% CI on the state CVAP
   denominator; comparisons across small states or narrow cycle-to-cycle changes should account
   for denominator sampling uncertainty.
3. **Census CVAP special-tabulation 5-unit rounding caveat (Gordon 2026):**
   This module extracts unrounded 1-year ACS ``B29001`` Summary File estimates rather than the
   5-year Census CVAP Special Tabulation CSV (``State.csv``), which applies 5-unit rounding to
   both estimates and MOEs and blurs rapid multi-year demographic shifts across 5-year windows.
   When comparing against legacy 5-year ``State.csv`` outputs, expect both vintage differences
   and 5-unit rounding noise.
4. **OMB Statistical Policy Directive No. 15 (SPD 15) race-schema provenance:**
   ``race_schema_vintage`` records ``"spd15_1997"`` for ACS vintages prior to 2027 and
   ``"spd15_2024"`` for ACS vintages 2027 and later so downstream demographic joins remain
   explicit about the revised federal race/ethnicity classification boundary.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
import io
import json
from pathlib import Path
from urllib import parse
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from eavs.config import EXTERNAL_DATA_DIR, RAW_DATA_DIR
from eavs.download import build_http_client, download_verified_file

CVAP_MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "cvap_manifest.json"
STATE_CVAP_RAW_DIR: Path = RAW_DATA_DIR / "census_cvap"
STATE_CVAP_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "state_cvap_1yr.parquet"
ELECTION_TO_CVAP_VINTAGE: dict[int, int] = {2020: 2019, 2022: 2021, 2024: 2023, 2026: 2025}

PARQUET_KWARGS: dict[str, object] = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}

# Verified 52-state canonical table (50 states + DC + PR; excludes AS/GU/MP/VI).
# Note lowercase 'o' in "DistrictofColumbia" on www2.census.gov 2019 Apache index.
# Tuple format: (state_fips, State_Abbr, state_join, acs_2019_dir)
STATE_CVAP_STATES: tuple[tuple[str, str, str, str], ...] = (
    ("01", "AL", "Alabama", "Alabama"),
    ("02", "AK", "Alaska", "Alaska"),
    ("04", "AZ", "Arizona", "Arizona"),
    ("05", "AR", "Arkansas", "Arkansas"),
    ("06", "CA", "California", "California"),
    ("08", "CO", "Colorado", "Colorado"),
    ("09", "CT", "Connecticut", "Connecticut"),
    ("10", "DE", "Delaware", "Delaware"),
    ("11", "DC", "District of Columbia", "DistrictofColumbia"),
    ("12", "FL", "Florida", "Florida"),
    ("13", "GA", "Georgia", "Georgia"),
    ("15", "HI", "Hawaii", "Hawaii"),
    ("16", "ID", "Idaho", "Idaho"),
    ("17", "IL", "Illinois", "Illinois"),
    ("18", "IN", "Indiana", "Indiana"),
    ("19", "IA", "Iowa", "Iowa"),
    ("20", "KS", "Kansas", "Kansas"),
    ("21", "KY", "Kentucky", "Kentucky"),
    ("22", "LA", "Louisiana", "Louisiana"),
    ("23", "ME", "Maine", "Maine"),
    ("24", "MD", "Maryland", "Maryland"),
    ("25", "MA", "Massachusetts", "Massachusetts"),
    ("26", "MI", "Michigan", "Michigan"),
    ("27", "MN", "Minnesota", "Minnesota"),
    ("28", "MS", "Mississippi", "Mississippi"),
    ("29", "MO", "Missouri", "Missouri"),
    ("30", "MT", "Montana", "Montana"),
    ("31", "NE", "Nebraska", "Nebraska"),
    ("32", "NV", "Nevada", "Nevada"),
    ("33", "NH", "New Hampshire", "NewHampshire"),
    ("34", "NJ", "New Jersey", "NewJersey"),
    ("35", "NM", "New Mexico", "NewMexico"),
    ("36", "NY", "New York", "NewYork"),
    ("37", "NC", "North Carolina", "NorthCarolina"),
    ("38", "ND", "North Dakota", "NorthDakota"),
    ("39", "OH", "Ohio", "Ohio"),
    ("40", "OK", "Oklahoma", "Oklahoma"),
    ("41", "OR", "Oregon", "Oregon"),
    ("42", "PA", "Pennsylvania", "Pennsylvania"),
    ("44", "RI", "Rhode Island", "RhodeIsland"),
    ("45", "SC", "South Carolina", "SouthCarolina"),
    ("46", "SD", "South Dakota", "SouthDakota"),
    ("47", "TN", "Tennessee", "Tennessee"),
    ("48", "TX", "Texas", "Texas"),
    ("49", "UT", "Utah", "Utah"),
    ("50", "VT", "Vermont", "Vermont"),
    ("51", "VA", "Virginia", "Virginia"),
    ("53", "WA", "Washington", "Washington"),
    ("54", "WV", "West Virginia", "WestVirginia"),
    ("55", "WI", "Wisconsin", "Wisconsin"),
    ("56", "WY", "Wyoming", "Wyoming"),
    ("72", "PR", "Puerto Rico", "PuertoRico"),
)

STATE_FIPS_TO_META: dict[str, tuple[str, str]] = {
    fips: (abbr, state_join) for fips, abbr, state_join, _ in STATE_CVAP_STATES
}

_SCHEMA_COLUMNS: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_join", pa.string()),
    ("cvap_est", pa.int64()),
    ("cvap_moe", pa.int64()),
    ("cvap_vintage", pa.int64()),
    ("race_schema_vintage", pa.string()),
)


def race_schema_vintage_for_acs_year(acs_year: int) -> str:
    """Return 'spd15_1997' for ACS < 2027 and 'spd15_2024' for ACS >= 2027 (OMB SPD 15)."""
    year = int(acs_year)
    if year <= 0:
        raise ValueError(f"Invalid ACS vintage year: {acs_year!r}")
    return "spd15_2024" if year >= 2027 else "spd15_1997"


def load_cvap_manifest(manifest_path: Path = CVAP_MANIFEST_PATH) -> dict:
    """Load and validate the Census 1-year ACS CVAP manifest JSON."""
    data = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("vintages"), dict):
        raise ValueError(f"Invalid CVAP manifest structure in {manifest_path}.")
    return data


def _parse_nonneg_int(raw_value: str, *, field_name: str, context: str) -> int:
    text = raw_value.strip()
    if not text:
        raise ValueError(f"Missing integer for {field_name} in {context}.")
    try:
        value = int(text)
    except ValueError as exc:
        raise ValueError(f"Non-integer value {raw_value!r} for {field_name} in {context}.") from exc
    if value < 0:
        raise ValueError(f"Negative value {value} for {field_name} in {context}.")
    return value


def _to_canonical_cvap_df(records: Sequence[dict[str, object]]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame(
            {col: pd.Series([], dtype=pd.ArrowDtype(pa_type)) for col, pa_type in _SCHEMA_COLUMNS}
        )
    df = pd.DataFrame(records)
    for col, pa_type in _SCHEMA_COLUMNS:
        if col not in df.columns:
            raise ValueError(f"Missing required CVAP output column: {col!r}")
        if pa.types.is_integer(pa_type):
            if df[col].isna().any():
                raise ValueError(f"Null value in non-nullable CVAP column {col!r}.")
            df[col] = pd.Series(
                [int(v) for v in df[col]],
                index=df.index,
                dtype=pd.ArrowDtype(pa_type),
            )
        else:
            if df[col].isna().any():
                raise ValueError(f"Null value in non-nullable CVAP column {col!r}.")
            df[col] = pd.Series(
                [str(v) for v in df[col]],
                index=df.index,
                dtype=pd.ArrowDtype(pa_type),
            )
    ordered = df[[col for col, _ in _SCHEMA_COLUMNS]].sort_values(
        ["Year", "State_Abbr"], kind="mergesort"
    )
    ordered = ordered.reset_index(drop=True)
    if ordered.duplicated(subset=["Year", "State_Abbr"]).any():
        dups = ordered[ordered.duplicated(subset=["Year", "State_Abbr"], keep=False)][
            ["Year", "State_Abbr"]
        ].to_dict(orient="records")
        raise ValueError(f"Duplicate (Year, State_Abbr) keys in state CVAP table: {dups}")
    return ordered


def parse_acs1_table_b29001(
    path: Path,
    *,
    cvap_vintage: int,
    election_year: int | None = None,
    expected_states: int | None = 52,
) -> pd.DataFrame:
    """Parse a pipe-delimited ACS 1-year table-based Summary File ``acsdt1yYYYY-b29001.dat``."""
    source_path = Path(path)
    vintage = int(cvap_vintage)
    resolved_election_year = vintage + 1 if election_year is None else int(election_year)
    race_vintage = race_schema_vintage_for_acs_year(vintage)

    records: list[dict[str, object]] = []
    seen_fips: set[str] = set()

    with source_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle, delimiter="|")
        header = next(reader, None)
        if header is None or len(header) < 3:
            raise ValueError(f"Empty or truncated header in {source_path}.")
        if (header[0], header[1], header[2]) != ("GEO_ID", "B29001_E001", "B29001_M001"):
            raise ValueError(
                f"Unexpected ACS B29001 header in {source_path}: "
                f"got {header[:3]!r}, expected ['GEO_ID', 'B29001_E001', 'B29001_M001']."
            )

        for line_no, row in enumerate(reader, start=2):
            if not row:
                continue
            geo_id = row[0].strip()
            if not geo_id.startswith("0400000US"):
                continue
            if len(row) < 3:
                raise ValueError(f"Truncated state row at line {line_no} of {source_path}.")
            if len(geo_id) != 11:
                raise ValueError(
                    f"Malformed state GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                )
            state_fips = geo_id[-2:]
            meta = STATE_FIPS_TO_META.get(state_fips)
            if meta is None:
                raise ValueError(
                    f"Unknown state FIPS {state_fips!r} (GEO_ID={geo_id!r}) in {source_path}."
                )
            if state_fips in seen_fips:
                raise ValueError(
                    f"Duplicate state FIPS {state_fips!r} (GEO_ID={geo_id!r}) in {source_path}."
                )
            seen_fips.add(state_fips)

            state_abbr, state_join = meta
            ctx = f"{source_path}:{line_no} ({state_abbr})"
            cvap_est = _parse_nonneg_int(row[1], field_name="B29001_E001", context=ctx)
            cvap_moe = _parse_nonneg_int(row[2], field_name="B29001_M001", context=ctx)
            records.append(
                {
                    "Year": resolved_election_year,
                    "State_Abbr": state_abbr,
                    "state_join": state_join,
                    "cvap_est": cvap_est,
                    "cvap_moe": cvap_moe,
                    "cvap_vintage": vintage,
                    "race_schema_vintage": race_vintage,
                }
            )

    if expected_states is not None and len(records) != expected_states:
        raise ValueError(
            f"Expected {expected_states} state rows in {source_path}, found {len(records)}."
        )
    return _to_canonical_cvap_df(records)


def _find_zip_member(zf: zipfile.ZipFile, expected_basename: str) -> str:
    target = expected_basename.lower()
    matches = [name for name in zf.namelist() if Path(name).name.lower() == target]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly 1 zip member matching {expected_basename!r}, found {matches!r}."
        )
    return matches[0]


def _extract_legacy_seq_value(
    zf: zipfile.ZipFile,
    member_name: str,
    logrecno: str,
    *,
    field_name: str,
    context: str,
) -> int:
    matched: list[list[str]] = []
    with zf.open(member_name, "r") as raw_stream:
        text_stream = io.TextIOWrapper(raw_stream, encoding="latin-1", newline="")
        for row in csv.reader(text_stream):
            if not row:
                continue
            if len(row) < 7:
                continue
            if row[5].strip() == logrecno:
                matched.append(row)
    if len(matched) != 1:
        raise ValueError(
            f"Expected exactly 1 row for LOGRECNO={logrecno!r} in {member_name} ({context}), "
            f"found {len(matched)}."
        )
    return _parse_nonneg_int(
        matched[0][6], field_name=field_name, context=f"{context}:{member_name}"
    )


def parse_acs1_2019_state_b29001(
    zip_path: Path,
    geo_csv_path: Path,
    *,
    election_year: int = 2020,
    expected_state_fips: str | None = None,
) -> dict[str, object]:
    """Parse one state's legacy 2019 1-year ACS Sequence 0178 zip + geography CSV pair."""
    zpath = Path(zip_path)
    gpath = Path(geo_csv_path)

    geo_matches: list[list[str]] = []
    with gpath.open("r", encoding="latin-1", newline="") as handle:
        for row in csv.reader(handle):
            if not row:
                continue
            if len(row) < 50:
                raise ValueError(
                    f"Malformed geography row (expected >= 50 cols, got {len(row)}) in {gpath}."
                )
            if row[2].strip() == "040" and row[3].strip() == "00":
                geo_matches.append(row)

    if len(geo_matches) != 1:
        raise ValueError(
            f"Expected exactly 1 SUMLEVEL=040 / COMPONENT=00 row in {gpath}, "
            f"found {len(geo_matches)}."
        )
    geo_row = geo_matches[0]
    logrecno = geo_row[4].strip()
    if not logrecno:
        raise ValueError(f"Empty LOGRECNO in {gpath}.")

    state_fips = geo_row[9].strip().zfill(2)
    geoid = geo_row[48].strip()
    if geoid and not geoid.endswith(state_fips):
        raise ValueError(f"GEOID {geoid!r} does not match STATE FIPS {state_fips!r} in {gpath}.")
    if expected_state_fips is not None:
        exp_fips = expected_state_fips.strip().zfill(2)
        if state_fips != exp_fips:
            raise ValueError(
                f"State FIPS mismatch in {gpath}: expected {exp_fips!r}, got {state_fips!r}."
            )

    meta = STATE_FIPS_TO_META.get(state_fips)
    if meta is None:
        raise ValueError(f"Unknown state FIPS {state_fips!r} in {gpath}.")
    state_abbr, state_join = meta
    st_lower = state_abbr.lower()

    with zipfile.ZipFile(zpath, "r") as zf:
        e_member = _find_zip_member(zf, f"e20191{st_lower}0178000.txt")
        m_member = _find_zip_member(zf, f"m20191{st_lower}0178000.txt")
        cvap_est = _extract_legacy_seq_value(
            zf, e_member, logrecno, field_name="B29001_001E", context=str(zpath)
        )
        cvap_moe = _extract_legacy_seq_value(
            zf, m_member, logrecno, field_name="B29001_001M", context=str(zpath)
        )

    return {
        "Year": int(election_year),
        "State_Abbr": state_abbr,
        "state_join": state_join,
        "cvap_est": cvap_est,
        "cvap_moe": cvap_moe,
        "cvap_vintage": 2019,
        "race_schema_vintage": race_schema_vintage_for_acs_year(2019),
    }


def _download_atomic_file(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    label: str = "",
) -> Path:
    """Download `url` to `dest` via a `.tmp` file with fail-closed cleanup; reuse if present."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        return dest

    tmp_path = dest.with_suffix(f"{dest.suffix}.tmp")
    context = f" ({label})" if label else ""
    logger.debug(f"Downloading {url}{context} to {dest}.")
    try:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with tmp_path.open("wb") as out_f:
                for chunk in resp.iter_bytes():
                    out_f.write(chunk)
        tmp_path.replace(dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def _manifest_entry_for_election_year(manifest: dict, election_year: int) -> tuple[int, dict]:
    ey = int(election_year)
    vintages: dict = manifest["vintages"]
    for vintage_key, entry in vintages.items():
        if int(entry.get("election_year", int(vintage_key) + 1)) == ey:
            return int(entry.get("cvap_vintage", int(vintage_key))), entry
    if ey in ELECTION_TO_CVAP_VINTAGE:
        vintage = ELECTION_TO_CVAP_VINTAGE[ey]
        if str(vintage) in vintages:
            return vintage, vintages[str(vintage)]
    raise ValueError(f"No CVAP manifest entry found for election_year={election_year!r}.")


def download_state_cvap_sources(
    *,
    election_years: Sequence[int] = (2020, 2022, 2024, 2026),
    raw_dir: Path = STATE_CVAP_RAW_DIR,
    manifest_path: Path = CVAP_MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> dict[int, Path | list[tuple[str, Path, Path]]]:
    """Download zero-key Census 1-year ACS B29001 raw sources for requested election years."""
    manifest = load_cvap_manifest(manifest_path)
    root = Path(raw_dir)
    results: dict[int, Path | list[tuple[str, Path, Path]]] = {}

    with build_http_client(transport=transport) as client:
        for election_year in election_years:
            ey = int(election_year)
            cvap_vintage, entry = _manifest_entry_for_election_year(manifest, ey)
            fmt = str(entry.get("format", ""))
            vintage_dir = root / str(cvap_vintage)

            if fmt == "table_based_sf":
                url = str(entry["url"])
                expected_sha = str(entry.get("sha256sum") or entry.get("sha256") or "")
                filename = parse.urlparse(url).path.split("/")[-1]
                dest = vintage_dir / filename
                results[ey] = download_verified_file(
                    url,
                    dest,
                    expected_sha,
                    client=client,
                    label=f"ACS {cvap_vintage} 1-yr B29001",
                )
            elif fmt == "legacy_seq_by_state":
                base_url = str(entry["base_url"])
                zip_tpl = str(entry["zip_template"])
                geo_tpl = str(entry["geo_template"])
                file_hashes = entry.get("sha256")
                if not isinstance(file_hashes, dict):
                    file_hashes = {}

                state_pairs: list[tuple[str, Path, Path]] = []
                logger.info(
                    f"Ensuring {len(STATE_CVAP_STATES)} state pairs for ACS {cvap_vintage} "
                    f"(election year {ey}) in {vintage_dir}."
                )
                for state_fips, state_abbr, _state_join, acs_dir in STATE_CVAP_STATES:
                    st_lower = state_abbr.lower()
                    dir_base = base_url.format(dir_name=acs_dir)
                    zip_name = zip_tpl.format(st_lower=st_lower)
                    geo_name = geo_tpl.format(st_lower=st_lower)

                    zip_dest = vintage_dir / zip_name
                    geo_dest = vintage_dir / geo_name
                    for fname, dest in ((zip_name, zip_dest), (geo_name, geo_dest)):
                        url = f"{dir_base}{fname}"
                        pinned_sha = file_hashes.get(fname)
                        if pinned_sha:
                            download_verified_file(
                                url,
                                dest,
                                str(pinned_sha),
                                client=client,
                                label=f"ACS {cvap_vintage} {state_abbr} {fname}",
                            )
                        else:
                            _download_atomic_file(
                                url,
                                dest,
                                client=client,
                                label=f"ACS {cvap_vintage} {state_abbr} {fname}",
                            )
                    state_pairs.append((state_fips, zip_dest, geo_dest))
                results[ey] = state_pairs
            else:
                raise ValueError(f"Unsupported CVAP manifest format {fmt!r} for {cvap_vintage}.")

    return results


def build_state_cvap(
    *,
    election_years: Sequence[int] = (2020, 2022, 2024, 2026),
    raw_dir: Path = STATE_CVAP_RAW_DIR,
    out_path: Path | None = STATE_CVAP_PARQUET_PATH,
    manifest_path: Path = CVAP_MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Download, parse, validate, and optionally write ``state_cvap_1yr.parquet``."""
    manifest = load_cvap_manifest(manifest_path)
    downloaded = download_state_cvap_sources(
        election_years=election_years,
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        transport=transport,
    )

    frames: list[pd.DataFrame] = []
    for election_year in election_years:
        ey = int(election_year)
        cvap_vintage, entry = _manifest_entry_for_election_year(manifest, ey)
        expected_states = entry.get("expected_states", 52)
        expected_count = None if expected_states is None else int(expected_states)
        source = downloaded[ey]

        if isinstance(source, Path):
            frame = parse_acs1_table_b29001(
                source,
                cvap_vintage=cvap_vintage,
                election_year=ey,
                expected_states=expected_count,
            )
            frames.append(frame)
        else:
            records = [
                parse_acs1_2019_state_b29001(
                    zip_path,
                    geo_path,
                    election_year=ey,
                    expected_state_fips=state_fips,
                )
                for state_fips, zip_path, geo_path in source
            ]
            if expected_count is not None and len(records) != expected_count:
                raise ValueError(
                    f"Expected {expected_count} state records for ACS {cvap_vintage}, "
                    f"parsed {len(records)}."
                )
            frames.append(_to_canonical_cvap_df(records))

    if frames:
        combined = pd.concat(frames, ignore_index=True)
        out_df = _to_canonical_cvap_df(combined.to_dict(orient="records"))
    else:
        out_df = _to_canonical_cvap_df([])

    if out_path is not None:
        target = Path(out_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.with_suffix(f"{target.suffix}.tmp")
        try:
            out_df.to_parquet(tmp_path, **PARQUET_KWARGS)
            tmp_path.replace(target)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise
        logger.success(f"Saved {len(out_df)} state-year CVAP rows to {target}.")

    return out_df


def load_state_cvap(path: Path = STATE_CVAP_PARQUET_PATH) -> pd.DataFrame:
    """Load validated year-matched state CVAP Parquet with canonical Arrow dtypes."""
    target = Path(path)
    df = pd.read_parquet(target, engine="pyarrow", dtype_backend="pyarrow")
    expected_cols = [col for col, _ in _SCHEMA_COLUMNS]
    missing = [col for col in expected_cols if col not in df.columns]
    if missing:
        raise ValueError(f"State CVAP Parquet {target} is missing required columns: {missing}")
    return _to_canonical_cvap_df(df[expected_cols].to_dict(orient="records"))


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download and build zero-key prior-year 1-year ACS State CVAP (B29001)."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=list(ELECTION_TO_CVAP_VINTAGE.keys()),
        help="EAVS election years to include (default: 2020 2022 2024 2026).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=STATE_CVAP_RAW_DIR,
        help=f"Directory for cached raw Census files (default: {STATE_CVAP_RAW_DIR}).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=STATE_CVAP_PARQUET_PATH,
        help=f"Output Parquet path (default: {STATE_CVAP_PARQUET_PATH}).",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=CVAP_MANIFEST_PATH,
        help=f"CVAP manifest JSON path (default: {CVAP_MANIFEST_PATH}).",
    )
    parser.add_argument(
        "--download-only",
        action="store_true",
        help="Download raw Census files only without writing the output Parquet.",
    )
    args = parser.parse_args(argv)
    if args.download_only:
        download_state_cvap_sources(
            election_years=args.years,
            raw_dir=args.raw_dir,
            manifest_path=args.manifest,
        )
        return
    build_state_cvap(
        election_years=args.years,
        raw_dir=args.raw_dir,
        out_path=args.out,
        manifest_path=args.manifest,
    )


if __name__ == "__main__":
    main()
