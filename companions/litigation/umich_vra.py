"""UMich Law Voting Rights Initiative (VRI) VRA Section 2 litigation connector (Tier A).

Downloads, validates, and normalizes the University of Michigan Law School Voting Rights
Initiative Section 2 case database (1982-2024; 466 final-word opinions across 54 columns):

- Source CSV: ``https://voting.law.umich.edu/wp-content/uploads/2025/08/VRI-Database-August-2025.csv``
- Tier: ``A`` (zero API key, stored under ``data/{raw,external}/companions/litigation/umich_vra``)
- Entity grain: ``voter_aggregate`` (public court-opinion case metadata + state-year rollups;
  strictly PII-free and verified by ``assert_entity_grain_pii_clean``).

Real-data quirks handled deterministically (verified against the August 2025 CSV):
- Unicode en-dash in ``Practice Challenged – Description`` and trailing space in ``Notes ``.
- Unnamed overflow column ``Unnamed: 53`` (2 rows carrying ``"Brnovich guideposts analyzed"``)
  coalesced cleanly into ``notes``.
- Mixed-case ``Case Type`` (``"preliminary"`` vs ``"Preliminary"``), lowercase ``"y"`` flags in
  Gingles columns, and annotated parenthetical Y/N flags such as
  ``"N (though the statute was definitionally clarified in 2017)"``.
- Multi-value ``Practice Challenged`` (semicolon-delimited + ``"At-Large"``/``"At-large"``
  variants) and ``Governing Body`` (comma- and semicolon-delimited).
- State-court Bluebook abbreviations (e.g. ``"Md."``) alongside SCOTUS, circuit, and district
  courts, plus ``"N"`` null placeholders in ``If Coalition, P Groups``.
- Multi-state or full state/territory strings normalized cleanly to canonical 2-letter
  ``EAVS_STATE_ABBRS`` codes with multi-state attribution preserved in ``state_abbr_all``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import re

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
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    normalize_year_state_keys,
    parse_nonneg_int,
    safe_rate,
)

CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "litigation/umich_vra"

UMICH_VRA_CSV_URL: str = (
    "https://voting.law.umich.edu/wp-content/uploads/2025/08/VRI-Database-August-2025.csv"
)
RAW_CSV_FILENAME: str = "VRI-Database-August-2025.csv"
CASES_PARQUET_NAME: str = "umich_vra_cases.parquet"
STATE_YEAR_PARQUET_NAME: str = "umich_vra_state_year.parquet"

_STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "AMERICAN SAMOA": "AS",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "WASHINGTON DC": "DC",
    "WASHINGTON D C": "DC",
    "D C": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "GUAM": "GU",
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
    "NORTHERN MARIANA ISLANDS": "MP",
    "CNMI": "MP",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGIN ISLANDS": "VI",
    "U S VIRGIN ISLANDS": "VI",
    "US VIRGIN ISLANDS": "VI",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
}

_YN_FLAG_RE: re.Pattern[str] = re.compile(
    r"^(y|yes|true|1|n|no|false|0)(?:\s*\([^)]*\))?$",
    re.IGNORECASE,
)
_DISTRICT_COURT_RE: re.Pattern[str] = re.compile(
    r"^(?:[NSEWMC]\.\s*D\.|D\.)",
    re.IGNORECASE,
)
_FEDERAL_APPELLATE_RE: re.Pattern[str] = re.compile(
    r"(?:^(?:1[01]|[1-9])(?:st|nd|rd|th|d)\s+cir\.?$"
    r"|^(?:d\.?\s*c\.?|fed\.?)\s+cir\.?$"
    r"|\bu\.s\.\s+court\s+of\s+appeals\b"
    r"|\bcourt\s+of\s+appeals\s+for\s+the\b)",
    re.IGNORECASE,
)
_WASH_DC_COMMA_RE: re.Pattern[str] = re.compile(
    r"\bWashington\s*,\s*D\.?\s*C\.?",
    re.IGNORECASE,
)
_MULTI_STATE_SPLIT_RE: re.Pattern[str] = re.compile(r"\s*(?:[,;/|&]|\band\b)\s*", re.IGNORECASE)
_CIRCUIT_NUM_RE: re.Pattern[str] = re.compile(r"^(1[01]|[1-9])(?:st|nd|rd|th)?$", re.IGNORECASE)

_REQUIRED_NORM_HEADERS: tuple[str, ...] = (
    "case name",
    "citation",
    "court",
    "circuit",
    "year",
    "state",
    "case type",
    "success",
)

_CASE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("vri_case_id", pa.string()),
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_abbr_all", pa.string()),
    ("is_multi_state", pa.bool_()),
    ("case_name", pa.string()),
    ("citation", pa.string()),
    ("other_citations", pa.string()),
    ("court", pa.string()),
    ("court_level", pa.string()),
    ("federal_circuit", pa.string()),
    ("section5_covered", pa.bool_()),
    ("case_type", pa.string()),
    ("is_liability_case", pa.bool_()),
    ("is_preliminary_case", pa.bool_()),
    ("is_remedy_case", pa.bool_()),
    ("is_fees_case", pa.bool_()),
    ("practice_challenged", pa.string()),
    ("practice_challenged_description", pa.string()),
    ("challenges_redistricting", pa.bool_()),
    ("challenges_at_large", pa.bool_()),
    ("challenges_election_procedure", pa.bool_()),
    ("challenges_felon_disenfranchisement", pa.bool_()),
    ("challenges_majority_vote", pa.bool_()),
    ("challenges_appointment_control", pa.bool_()),
    ("is_non_dilution_case", pa.bool_()),
    ("governing_body", pa.string()),
    ("targets_state_gov", pa.bool_()),
    ("targets_county_gov", pa.bool_()),
    ("targets_city_gov", pa.bool_()),
    ("targets_school_gov", pa.bool_()),
    ("suit_filed_post_shelby", pa.bool_()),
    ("practice_enacted_post_shelby", pa.bool_()),
    ("plaintiff_success", pa.bool_()),
    ("intentional_discrimination_found", pa.bool_()),
    ("section2_violation_found", pa.bool_()),
    ("considered_gingles", pa.bool_()),
    ("gingles_1_considered", pa.bool_()),
    ("gingles_1_found", pa.bool_()),
    ("gingles_2_considered", pa.bool_()),
    ("gingles_2_found", pa.bool_()),
    ("gingles_3_considered", pa.bool_()),
    ("gingles_3_found", pa.bool_()),
    ("gingles_all_found", pa.bool_()),
    ("gingles_factors_considered_count", pa.int64()),
    ("gingles_factors_found_count", pa.int64()),
    ("considered_senate_factors", pa.bool_()),
    ("senate_1_considered", pa.bool_()),
    ("senate_1_found", pa.bool_()),
    ("senate_2_considered", pa.bool_()),
    ("senate_2_found", pa.bool_()),
    ("senate_3_considered", pa.bool_()),
    ("senate_3_found", pa.bool_()),
    ("senate_4_considered", pa.bool_()),
    ("senate_4_found", pa.bool_()),
    ("senate_5_considered", pa.bool_()),
    ("senate_5_found", pa.bool_()),
    ("senate_6_considered", pa.bool_()),
    ("senate_6_found", pa.bool_()),
    ("senate_7_considered", pa.bool_()),
    ("senate_7_found", pa.bool_()),
    ("senate_8_considered", pa.bool_()),
    ("senate_8_found", pa.bool_()),
    ("senate_9_considered", pa.bool_()),
    ("senate_9_found", pa.bool_()),
    ("senate_factors_considered_count", pa.int64()),
    ("senate_factors_found_count", pa.int64()),
    ("plaintiff_group_black", pa.bool_()),
    ("plaintiff_group_latino", pa.bool_()),
    ("plaintiff_group_american_indian", pa.bool_()),
    ("plaintiff_group_asian_american", pa.bool_()),
    ("plaintiff_group_coalition", pa.bool_()),
    ("plaintiff_group_white", pa.bool_()),
    ("plaintiff_coalition_groups", pa.string()),
    ("notes", pa.string()),
)

_STATE_YEAR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("vra_case_count", pa.int64()),
    ("vra_liability_case_count", pa.int64()),
    ("vra_preliminary_case_count", pa.int64()),
    ("vra_remedy_case_count", pa.int64()),
    ("vra_fees_case_count", pa.int64()),
    ("vra_non_dilution_case_count", pa.int64()),
    ("vra_election_procedure_case_count", pa.int64()),
    ("vra_redistricting_case_count", pa.int64()),
    ("vra_at_large_case_count", pa.int64()),
    ("vra_section5_covered_case_count", pa.int64()),
    ("vra_post_shelby_filed_count", pa.int64()),
    ("vra_plaintiff_success_count", pa.int64()),
    ("vra_plaintiff_success_rate", pa.float64()),
    ("vra_violation_determined_count", pa.int64()),
    ("vra_violation_found_count", pa.int64()),
    ("vra_violation_found_rate", pa.float64()),
    ("vra_intent_found_count", pa.int64()),
    ("vra_state_gov_target_count", pa.int64()),
    ("vra_local_gov_target_count", pa.int64()),
    ("vra_scotus_case_count", pa.int64()),
    ("vra_appellate_case_count", pa.int64()),
    ("vra_district_case_count", pa.int64()),
    ("federal_circuits", pa.string()),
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
    "umich_vra_cases": DatasetSpec(
        dataset_id="litigation_umich_vra_cases",
        table_name="umich_vra_cases",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("vri_case_id",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "University of Michigan Law School Voting Rights Initiative (VRI) Section 2 final-word "
            "published opinions database (1982-2024); Year is the judicial decision calendar year.",
            "Multi-state decisions record the primary state in State_Abbr and preserve all "
            "attributed jurisdictions in state_abbr_all.",
        ),
        description=(
            "UMich Law Voting Rights Initiative (VRI) VRA Section 2 case-level litigation "
            "database with Gingles and Senate factor codings."
        ),
        physical_name=CASES_PARQUET_NAME,
        tags=("litigation", "umich-vra", "vra-section-2", "courts"),
    ),
    "umich_vra_state_year": DatasetSpec(
        dataset_id="litigation_umich_vra_state_year",
        table_name="umich_vra_state_year",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived state-by-decision-year counts and plaintiff-success / violation-found rates "
            "aggregated from umich_vra_cases (multi-state cases attributed to each listed state).",
        ),
        description=(
            "State-by-year aggregate counts and outcome rates of VRA Section 2 litigation from "
            "the UMich Law VRI database."
        ),
        physical_name=STATE_YEAR_PARQUET_NAME,
        tags=("litigation", "umich-vra", "vra-section-2", "rollup"),
    ),
}


@dataclass(frozen=True)
class UmichVraOutputs:
    """Artifacts written by :func:`run_umich_vra`."""

    raw_csv_path: Path
    raw_sha256: str
    cases_parquet_path: Path
    cases_receipt_path: Path
    state_year_parquet_path: Path
    state_year_receipt_path: Path
    case_row_count: int
    state_year_row_count: int


def _normalize_header(name: str) -> str:
    """Normalize CSV column headers across en/em dashes, extra spaces, and case."""
    cleaned = str(name).replace("\ufeff", "").replace("\u2013", "-").replace("\u2014", "-")
    return re.sub(r"\s+", " ", cleaned).strip().lower()


def _parse_yn_flag(value: object, *, field_name: str, row_num: int) -> bool | None:
    """Parse VRI Y/N/blank flags, tolerating lowercase and parenthetical annotations."""
    text = clean_opt_str_scalar(value)
    if text is None or text.lower() in {"na", "n/a"}:
        return None
    match = _YN_FLAG_RE.match(text)
    if not match:
        raise ValueError(
            f"Unexpected boolean token {value!r} in UMich VRA column "
            f"{field_name!r} (row {row_num})."
        )
    token = match.group(1).lower()
    return token in {"y", "yes", "true", "1"}


def parse_state_abbr_field(raw_state: object, *, row_num: int = 0) -> tuple[str, str, bool]:
    """Normalize a single-state, multi-state, or territory string to canonical EAVS codes.

    Returns ``(primary_state_abbr, state_abbr_all, is_multi_state)``. Fails closed with
    :class:`ValueError` if empty or if any non-empty token is not a recognized US state/territory.
    """
    text = clean_opt_str_scalar(raw_state)
    if text is None:
        raise ValueError(f"Missing State value in UMich VRA row {row_num}.")
    # Protect "Washington, D.C." from comma splitting before splitting multi-state strings.
    protected = _WASH_DC_COMMA_RE.sub("DISTRICT OF COLUMBIA", text)
    raw_tokens = [tok.strip() for tok in _MULTI_STATE_SPLIT_RE.split(protected) if tok.strip()]
    if not raw_tokens:
        raise ValueError(f"Blank State value {raw_state!r} in UMich VRA row {row_num}.")

    resolved: list[str] = []
    for tok in raw_tokens:
        upper = tok.upper()
        if upper in EAVS_STATE_ABBRS:
            code = upper
        else:
            norm_name = re.sub(r"[^A-Z]+", " ", upper).strip()
            if norm_name in EAVS_STATE_ABBRS:
                code = norm_name
            elif norm_name in _STATE_NAME_TO_ABBR:
                code = _STATE_NAME_TO_ABBR[norm_name]
            else:
                raise ValueError(
                    f"Unrecognized State token {tok!r} (from {raw_state!r}) "
                    f"in UMich VRA row {row_num}."
                )
        if code not in resolved:
            resolved.append(code)

    return resolved[0], ",".join(resolved), len(resolved) > 1


def normalize_circuit(raw_circuit: object) -> str | None:
    """Normalize UMich VRA federal circuit identifiers (``'1'..'11'``, ``'DC'``, ``'FED'``)."""
    text = clean_opt_str_scalar(raw_circuit)
    if text is None:
        return None
    compact = re.sub(r"[\s.]+", "", text).upper()
    if compact in {"DC", "DCCIR", "DCCIRCUIT"}:
        return "DC"
    if compact in {"FED", "FEDERAL", "FEDCIR", "CAFC"}:
        return "FED"
    match = _CIRCUIT_NUM_RE.match(compact)
    if match:
        return match.group(1)
    return text


def classify_court_level(raw_court: str | None) -> str | None:
    """Classify Bluebook court strings into ``scotus|appellate|district|state``."""
    if raw_court is None:
        return None
    low = raw_court.strip().lower()
    if not low:
        return None
    if low in {"u.s.", "us", "scotus"} or "supreme court of the united states" in low:
        return "scotus"
    if _FEDERAL_APPELLATE_RE.search(raw_court.strip()):
        return "appellate"
    if _DISTRICT_COURT_RE.match(raw_court.strip()):
        return "district"
    return "state"


def _normalize_case_type(raw_case_type: object) -> str | None:
    text = clean_opt_str_scalar(raw_case_type)
    if text is None:
        return None
    low = text.lower()
    if low.startswith("liab"):
        return "liability"
    if low.startswith("prelim"):
        return "preliminary"
    if low.startswith("rem"):
        return "remedy"
    if low.startswith("fee"):
        return "fees"
    return "other"


def _normalize_semicolon_list(raw_text: object) -> str | None:
    text = clean_opt_str_scalar(raw_text)
    if text is None:
        return None
    parts = [re.sub(r"\s+", " ", part).strip() for part in re.split(r"[;]", text) if part.strip()]
    return "; ".join(parts) if parts else None


def _normalize_governing_body(raw_text: object) -> tuple[str | None, set[str]]:
    text = clean_opt_str_scalar(raw_text)
    if text is None:
        return None, set()
    parts = [re.sub(r"\s+", " ", p).strip() for p in re.split(r"[,;]", text) if p.strip()]
    canonical_parts: list[str] = []
    tokens_low: set[str] = set()
    for part in parts:
        low = part.lower()
        tokens_low.add(low)
        canonical = part.title() if low in {"state", "county", "city", "school", "other"} else part
        if canonical not in canonical_parts:
            canonical_parts.append(canonical)
    return "; ".join(canonical_parts) if canonical_parts else None, tokens_low


def _make_vri_case_id(
    year: int, state_abbr: str, citation: str | None, case_name: str | None
) -> str:
    payload = f"{year}|{state_abbr}|{citation or ''}|{case_name or ''}"
    return f"vri_{sha256(payload.encode('utf-8')).hexdigest()[:16]}"


def clean_umich_vra_dataframe(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Clean and normalize a raw UMich VRI Section 2 DataFrame into the canonical case table."""
    if raw_df.empty:
        return apply_arrow_schema(pd.DataFrame(), _CASE_SCHEMA)

    col_lookup: dict[str, str] = {}
    unnamed_cols: list[str] = []
    for raw_col in raw_df.columns:
        raw_str = str(raw_col)
        norm = _normalize_header(raw_str)
        if norm.startswith("unnamed:"):
            unnamed_cols.append(raw_str)
            continue
        col_lookup.setdefault(norm, raw_str)

    missing = [req for req in _REQUIRED_NORM_HEADERS if req not in col_lookup]
    if missing:
        raise ValueError(f"UMich VRA CSV missing required column(s): {missing}")

    def _cell(row: dict[str, object], *norm_names: str) -> object:
        for norm_name in norm_names:
            actual = col_lookup.get(norm_name)
            if actual is not None:
                return row.get(actual)
        return None

    records: list[dict[str, object]] = []
    for idx, row in enumerate(raw_df.to_dict(orient="records"), start=2):
        case_name = clean_opt_str_scalar(_cell(row, "case name"))
        citation = clean_opt_str_scalar(_cell(row, "citation"))
        if case_name is None and citation is None:
            # Skip completely blank trailing CSV rows if any ever appear.
            continue

        year = parse_nonneg_int(
            _cell(row, "year"),
            field_name="Year",
            context=f"UMich VRA row {idx}",
        )
        assert year is not None
        if year < 1965 or year > 2100:
            raise ValueError(f"Out-of-range VRA decision Year {year} in UMich VRA row {idx}.")

        primary_state, state_all, is_multi_state = parse_state_abbr_field(
            _cell(row, "state"),
            row_num=idx,
        )
        court_clean = clean_opt_str_scalar(_cell(row, "court"))
        if court_clean is not None:
            court_clean = re.sub(r"\s+", " ", court_clean)
        court_level = classify_court_level(court_clean)
        circuit = normalize_circuit(_cell(row, "circuit"))

        case_type = _normalize_case_type(_cell(row, "case type"))
        practice = _normalize_semicolon_list(_cell(row, "practice challenged"))
        practice_low = (practice or "").lower()
        practice_desc = clean_opt_str_scalar(
            _cell(row, "practice challenged - description", "practice challenged description")
        )
        gov_body, gov_tokens = _normalize_governing_body(_cell(row, "governing body"))

        g1c = _parse_yn_flag(_cell(row, "g1c - large and compact"), field_name="G1c", row_num=idx)
        g1f = _parse_yn_flag(_cell(row, "g1f"), field_name="G1f", row_num=idx)
        g2c = _parse_yn_flag(_cell(row, "g2c - cohesive"), field_name="G2c", row_num=idx)
        g2f = _parse_yn_flag(_cell(row, "g2f"), field_name="G2f", row_num=idx)
        g3c = _parse_yn_flag(_cell(row, "g3c - maj block voting"), field_name="G3c", row_num=idx)
        g3f = _parse_yn_flag(_cell(row, "g3f"), field_name="G3f", row_num=idx)
        gall = _parse_yn_flag(_cell(row, "gall"), field_name="Gall", row_num=idx)

        senate_specs = (
            (1, "1c - history", "1f"),
            (2, "2c - polarized", "2f"),
            (3, "3c - disc practices", "3f"),
            (4, "4c - slating", "4f"),
            (5, "5c - effects", "5f"),
            (6, "6c - racial appeals", "6f"),
            (7, "7c - minority officials", "7f"),
            (8, "8c - responsiveness", "8f"),
            (9, "9c - policy justification", "9f"),
        )
        senate_values: dict[str, bool | None] = {}
        senate_c_count = 0
        senate_f_count = 0
        for num, c_hdr, f_hdr in senate_specs:
            c_val = _parse_yn_flag(_cell(row, c_hdr), field_name=c_hdr, row_num=idx)
            f_val = _parse_yn_flag(_cell(row, f_hdr), field_name=f_hdr, row_num=idx)
            senate_values[f"senate_{num}_considered"] = c_val
            senate_values[f"senate_{num}_found"] = f_val
            if c_val is True:
                senate_c_count += 1
            if f_val is True:
                senate_f_count += 1

        coalition_groups = clean_opt_str_scalar(_cell(row, "if coalition, p groups"))
        if coalition_groups is not None and coalition_groups.upper() in {"N", "NO", "NA", "N/A"}:
            coalition_groups = None

        note_parts: list[str] = []
        base_note = clean_opt_str_scalar(_cell(row, "notes"))
        if base_note is not None:
            note_parts.append(base_note)
        for ucol in unnamed_cols:
            extra = clean_opt_str_scalar(row.get(ucol))
            if extra is not None and extra not in note_parts:
                note_parts.append(extra)
        merged_notes = "; ".join(note_parts) if note_parts else None

        rec: dict[str, object] = {
            "vri_case_id": _make_vri_case_id(year, primary_state, citation, case_name),
            "Year": year,
            "State_Abbr": primary_state,
            "state_abbr_all": state_all,
            "is_multi_state": is_multi_state,
            "case_name": case_name,
            "citation": citation,
            "other_citations": clean_opt_str_scalar(
                _cell(
                    row,
                    "other citations (cases) that might be relevant",
                    "other citation",
                    "other citations",
                )
            ),
            "court": court_clean,
            "court_level": court_level,
            "federal_circuit": circuit,
            "section5_covered": _parse_yn_flag(
                _cell(row, "covered"), field_name="Covered", row_num=idx
            ),
            "case_type": case_type,
            "is_liability_case": case_type == "liability",
            "is_preliminary_case": case_type == "preliminary",
            "is_remedy_case": case_type == "remedy",
            "is_fees_case": case_type == "fees",
            "practice_challenged": practice,
            "practice_challenged_description": practice_desc,
            "challenges_redistricting": (
                "reapportionment" in practice_low or "redistricting" in practice_low
            ),
            "challenges_at_large": "at-large" in practice_low,
            "challenges_election_procedure": "election procedure" in practice_low,
            "challenges_felon_disenfranchisement": "felon disenfranchisement" in practice_low,
            "challenges_majority_vote": "majority vote" in practice_low,
            "challenges_appointment_control": (
                "appointment" in practice_low or "state control" in practice_low
            ),
            "is_non_dilution_case": _parse_yn_flag(
                _cell(row, "non-dilution case?", "non-dilution case"),
                field_name="Non-Dilution Case?",
                row_num=idx,
            ),
            "governing_body": gov_body,
            "targets_state_gov": "state" in gov_tokens,
            "targets_county_gov": "county" in gov_tokens,
            "targets_city_gov": "city" in gov_tokens,
            "targets_school_gov": "school" in gov_tokens,
            "suit_filed_post_shelby": _parse_yn_flag(
                _cell(row, "suit filed subsequent to shelby county"),
                field_name="Suit Filed Subsequent to Shelby County",
                row_num=idx,
            ),
            "practice_enacted_post_shelby": _parse_yn_flag(
                _cell(row, "practice enacted subsequent to shelby county"),
                field_name="Practice Enacted Subsequent to Shelby County",
                row_num=idx,
            ),
            "plaintiff_success": _parse_yn_flag(
                _cell(row, "success"), field_name="Success", row_num=idx
            ),
            "intentional_discrimination_found": _parse_yn_flag(
                _cell(row, "intent"), field_name="Intent", row_num=idx
            ),
            "section2_violation_found": _parse_yn_flag(
                _cell(row, "violation"), field_name="Violation", row_num=idx
            ),
            "considered_gingles": _parse_yn_flag(
                _cell(row, "considered gingles factors"),
                field_name="Considered Gingles Factors",
                row_num=idx,
            ),
            "gingles_1_considered": g1c,
            "gingles_1_found": g1f,
            "gingles_2_considered": g2c,
            "gingles_2_found": g2f,
            "gingles_3_considered": g3c,
            "gingles_3_found": g3f,
            "gingles_all_found": gall,
            "gingles_factors_considered_count": sum(v is True for v in (g1c, g2c, g3c)),
            "gingles_factors_found_count": sum(v is True for v in (g1f, g2f, g3f)),
            "considered_senate_factors": _parse_yn_flag(
                _cell(row, "considered senate factors"),
                field_name="Considered Senate Factors",
                row_num=idx,
            ),
            **senate_values,
            "senate_factors_considered_count": senate_c_count,
            "senate_factors_found_count": senate_f_count,
            "plaintiff_group_black": _parse_yn_flag(
                _cell(row, "black"), field_name="Black", row_num=idx
            ),
            "plaintiff_group_latino": _parse_yn_flag(
                _cell(row, "latino"), field_name="Latino", row_num=idx
            ),
            "plaintiff_group_american_indian": _parse_yn_flag(
                _cell(row, "american indian"), field_name="American Indian", row_num=idx
            ),
            "plaintiff_group_asian_american": _parse_yn_flag(
                _cell(row, "asian american"), field_name="Asian American", row_num=idx
            ),
            "plaintiff_group_coalition": _parse_yn_flag(
                _cell(row, "coalition"), field_name="Coalition", row_num=idx
            ),
            "plaintiff_group_white": _parse_yn_flag(
                _cell(row, "white"), field_name="White", row_num=idx
            ),
            "plaintiff_coalition_groups": coalition_groups,
            "notes": merged_notes,
        }
        records.append(rec)

    out = apply_arrow_schema(pd.DataFrame(records), _CASE_SCHEMA)
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out = out.sort_values(
            ["Year", "State_Abbr", "case_name", "citation"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)
    return out


def parse_umich_vra_csv(csv_path: Path) -> pd.DataFrame:
    """Read a UMich VRI Section 2 CSV from disk (UTF-8-SIG with CP1252 fallback) and clean it."""
    target = Path(csv_path)
    try:
        raw_df = pd.read_csv(target, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    except UnicodeDecodeError:
        raw_df = pd.read_csv(target, dtype=str, keep_default_na=False, encoding="cp1252")
    return clean_umich_vra_dataframe(raw_df)


def summarize_umich_vra_state_year(cases_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate case-level UMich VRA Section 2 records to unique ``(Year, State_Abbr)`` counts.

    Multi-state cases (if present) are attributed to each state listed in ``state_abbr_all``.
    """
    if cases_df.empty:
        return apply_arrow_schema(pd.DataFrame(), _STATE_YEAR_SCHEMA)

    expanded_rows: list[dict[str, object]] = []
    for row in cases_df.to_dict(orient="records"):
        year = row.get("Year")
        if year is None or pd.isna(year):
            continue
        state_all = clean_opt_str_scalar(row.get("state_abbr_all")) or clean_opt_str_scalar(
            row.get("State_Abbr")
        )
        if state_all is None:
            continue
        states = [s.strip().upper() for s in state_all.split(",") if s.strip()]
        for st in states:
            expanded_rows.append({**row, "Year": int(year), "State_Abbr": st})

    if not expanded_rows:
        return apply_arrow_schema(pd.DataFrame(), _STATE_YEAR_SCHEMA)

    work = pd.DataFrame(expanded_rows)

    def _bool_true(series: pd.Series) -> pd.Series:
        return series.astype("boolean").fillna(False).astype("int64")

    work["_is_local_gov"] = (
        work["targets_county_gov"].astype("boolean").fillna(False)
        | work["targets_city_gov"].astype("boolean").fillna(False)
        | work["targets_school_gov"].astype("boolean").fillna(False)
    ).astype("int64")
    work["_violation_det"] = work["section2_violation_found"].notna().astype("int64")
    work["_is_scotus"] = (work["court_level"] == "scotus").fillna(False).astype("int64")
    work["_is_appellate"] = (work["court_level"] == "appellate").fillna(False).astype("int64")
    work["_is_district"] = (work["court_level"] == "district").fillna(False).astype("int64")

    bool_map = {
        "is_liability_case": "_liab",
        "is_preliminary_case": "_prelim",
        "is_remedy_case": "_rem",
        "is_fees_case": "_fees",
        "is_non_dilution_case": "_nondil",
        "challenges_election_procedure": "_eproc",
        "challenges_redistricting": "_redist",
        "challenges_at_large": "_atlarge",
        "section5_covered": "_sec5",
        "suit_filed_post_shelby": "_postshelby",
        "plaintiff_success": "_success",
        "section2_violation_found": "_viol",
        "intentional_discrimination_found": "_intent",
        "targets_state_gov": "_stategov",
    }
    for src_col, tmp_col in bool_map.items():
        work[tmp_col] = _bool_true(work[src_col])

    def _join_circuits(series: pd.Series) -> str | None:
        vals = sorted({str(v) for v in series.dropna().tolist() if str(v).strip()})
        return ";".join(vals) if vals else None

    grouped = (
        work.groupby(["Year", "State_Abbr"], as_index=False, sort=True)
        .agg(
            vra_case_count=("vri_case_id", "count"),
            vra_liability_case_count=("_liab", "sum"),
            vra_preliminary_case_count=("_prelim", "sum"),
            vra_remedy_case_count=("_rem", "sum"),
            vra_fees_case_count=("_fees", "sum"),
            vra_non_dilution_case_count=("_nondil", "sum"),
            vra_election_procedure_case_count=("_eproc", "sum"),
            vra_redistricting_case_count=("_redist", "sum"),
            vra_at_large_case_count=("_atlarge", "sum"),
            vra_section5_covered_case_count=("_sec5", "sum"),
            vra_post_shelby_filed_count=("_postshelby", "sum"),
            vra_plaintiff_success_count=("_success", "sum"),
            vra_violation_determined_count=("_violation_det", "sum"),
            vra_violation_found_count=("_viol", "sum"),
            vra_intent_found_count=("_intent", "sum"),
            vra_state_gov_target_count=("_stategov", "sum"),
            vra_local_gov_target_count=("_is_local_gov", "sum"),
            vra_scotus_case_count=("_is_scotus", "sum"),
            vra_appellate_case_count=("_is_appellate", "sum"),
            vra_district_case_count=("_is_district", "sum"),
            federal_circuits=("federal_circuit", _join_circuits),
        )
        .reset_index(drop=True)
    )
    grouped["vra_plaintiff_success_rate"] = safe_rate(
        grouped["vra_plaintiff_success_count"],
        grouped["vra_case_count"],
    )
    grouped["vra_violation_found_rate"] = safe_rate(
        grouped["vra_violation_found_count"],
        grouped["vra_violation_determined_count"],
    )
    grouped = normalize_year_state_keys(
        grouped,
        context="umich_vra_state_year",
        require_unique=True,
    )
    return apply_arrow_schema(grouped, _STATE_YEAR_SCHEMA)


def run_umich_vra(
    *,
    data_dir: Path | None = None,
    url: str = UMICH_VRA_CSV_URL,
    raw_csv_path: Path | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
    offline: bool = False,
) -> UmichVraOutputs:
    """Download/load UMich VRI Section 2 CSV and write case-level + state-year Parquets."""
    layout = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    if raw_csv_path is not None:
        csv_path = Path(raw_csv_path)
        if not csv_path.is_file():
            raise FileNotFoundError(f"UMich VRA raw CSV not found: {csv_path}")
        raw_digest = file_sha256(csv_path)
    else:
        csv_path, raw_digest = fetch_with_content_guard(
            url,
            layout.raw_dir / RAW_CSV_FILENAME,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            client=client,
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="UMich VRI VRA Section 2 CSV",
        )

    cases_df = parse_umich_vra_csv(csv_path)
    state_year_df = summarize_umich_vra_state_year(cases_df)

    cases_pq, cases_rec = write_parquet_with_receipt(
        cases_df,
        layout.external_dir / CASES_PARQUET_NAME,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_digest,
        extra_meta={
            "connector": "umich_vra",
            "grain": "case_level",
            "year_min": int(cases_df["Year"].min()) if not cases_df.empty else None,
            "year_max": int(cases_df["Year"].max()) if not cases_df.empty else None,
            "unique_states": int(cases_df["State_Abbr"].nunique()) if not cases_df.empty else 0,
        },
    )
    sy_pq, sy_rec = write_parquet_with_receipt(
        state_year_df,
        layout.external_dir / STATE_YEAR_PARQUET_NAME,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_digest,
        extra_meta={
            "connector": "umich_vra",
            "grain": "state_year",
            "year_min": int(state_year_df["Year"].min()) if not state_year_df.empty else None,
            "year_max": int(state_year_df["Year"].max()) if not state_year_df.empty else None,
            "unique_states": (
                int(state_year_df["State_Abbr"].nunique()) if not state_year_df.empty else 0
            ),
        },
    )

    logger.success(
        f"UMich VRA S2 complete: {len(cases_df)} cases -> {cases_pq}, "
        f"{len(state_year_df)} state-year rows -> {sy_pq}."
    )
    return UmichVraOutputs(
        raw_csv_path=csv_path,
        raw_sha256=raw_digest,
        cases_parquet_path=cases_pq,
        cases_receipt_path=cases_rec,
        state_year_parquet_path=sy_pq,
        state_year_receipt_path=sy_rec,
        case_row_count=len(cases_df),
        state_year_row_count=len(state_year_df),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and clean UMich Law VRI Section 2 litigation database (Tier A)."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Root data directory (defaults to EAVS_DATA_DIR / repo data/).",
    )
    parser.add_argument(
        "--raw-csv",
        type=Path,
        default=None,
        help="Optional pre-downloaded UMich VRI CSV path to parse directly.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Rebuild Parquets strictly from cached raw CSV with zero network requests.",
    )
    args = parser.parse_args(argv)
    run_umich_vra(
        data_dir=args.data_dir,
        raw_csv_path=args.raw_csv,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
