#!/usr/bin/env python3
"""Standalone offline Zero-PII Partner DuckDB Voter-Roll Churn Exporter.

Designed to run completely offline inside a partner organization's firewall over licensed
voter files (L2, Catalist, TargetSmart, or in-state restricted extracts) with:
- ZERO eavs_clc imports and ZERO outbound network calls.
- Dependencies strictly limited to Python stdlib, ``duckdb``, and ``pyarrow``.
- Vendored hardened camelCase/dotted PII column guard (matching companions/common.py).
- Utah privacy-tier guardrail (MN2) excluding protected/at-risk/confidential voter records.
- Independent 1D/2D aggregate Parquets with exact fixed-point primary + complementary
  k >= 11 cell suppression preventing marginal subtraction or cross-table recovery.
- Minimal ODCS v3.2.0 (``urn:ddk:odcs:arrow-declaration:3``) Arrow-footer metadata &
  sibling ``.odcs.json`` + ``.sha256.json`` receipt emission.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Constants & Canonical Controlled Vocabularies
# ---------------------------------------------------------------------------

ODCS_API_VERSION: str = "v3.2.0"
ODCS_CONTRACT_VERSION: str = "1.0.0"
DDK_ARROW_EXACT_PROFILE: str = "urn:ddk:odcs:arrow-declaration:3"
DDK_ARROW_OBSERVER_PROFILE: str = "urn:ddk:metadata:arrow-odcs:3"
DEFAULT_MIN_CELL_K: int = 11
ALLOWED_DATA_LICENSES: frozenset[str] = frozenset({"CC0-1.0", "CC-BY-NC-4.0"})

_STATE_ABBR_RE = re.compile(r"^[A-Z]{2}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
_REMOTE_URI_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:/")

CANONICAL_CORE_TRANSITIONS: tuple[tuple[str, str], ...] = (
    ("t0_panel", "active_to_active"),
    ("t0_panel", "active_to_inactive"),
    ("t0_panel", "active_to_removed"),
    ("t0_panel", "active_to_dropped_from_file"),
    ("t0_panel", "inactive_to_active"),
    ("t0_panel", "inactive_to_inactive"),
    ("t0_panel", "inactive_to_removed"),
    ("t0_panel", "inactive_to_dropped_from_file"),
    ("t1_entrants", "new_active"),
    ("t1_entrants", "new_inactive"),
)

# Utah MN2 and general confidential/protected voter reason tokens that MUST be excluded.
PROTECTED_REASON_TOKENS: tuple[str, ...] = (
    "voters_removed_at_risk",
    "voters_removed_private",
    "voters_removed_withheld",
    "at_risk",
    "at-risk",
    "safe_at_home",
    "safe at home",
    "address_confidentiality",
    "address confidentiality",
    "confidential_voter",
    "protected_voter",
    "domestic_violence",
)

# ---------------------------------------------------------------------------
# Vendored Hardened PII Column Guard (mirrors companions/common.py)
# ---------------------------------------------------------------------------

_GLOBAL_PII_BLOCK_RE = re.compile(
    r"^contact\d*$|"
    r"(^|_)(ssn|social_?sec(?:urity)?|dob|date_?of_?birth|birth_?date|birth_?year|voter_?id|"
    r"sos_?voter|ncid|county_?voter_?id|drivers?_?lic(?:ense)?(?:_?num(?:ber)?)?\d*|"
    r"ip_?addr|user_?ip|remote_?addr|"
    r"lalvoterid|dwid|dw_?id|voter_?base_?id|t_?smart_?exact_?track|voter_?hmac|"
    r"voter_?reg(?:istration)?_?num(?:ber)?|"
    r"contact\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|person|user|"
    r"addr(?:ess)?|info|num(?:ber)?)|"
    r"poc\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|contact|person|user|"
    r"addr(?:ess)?|info|num(?:ber)?)|"
    r"editor\d*|creator\d*|last_?edited_?user\d*|last_?edit_?user\d*|edit_?user\d*|"
    r"created_?user\d*|create_?user\d*|"
    r"modified_?by\d*|updated_?by\d*|last_?edited_?by\d*|edited_?by\d*|created_?by\d*|"
    r"staff_?name\d*|clerk_?name\d*)($|_)",
    re.IGNORECASE,
)

_VOTER_AGG_PII_BLOCK_RE = re.compile(
    r"(^|_)(first_?name|last_?name|middle_?name|midl_?name|full_?name|voter_?name|"
    r"(?:street|res|mail(?:ing)?|home)_?addr(?:ess)?\d*|"
    r"(?:res|mail(?:ing)?|home)_?street(?:_?addr(?:ess)?)?\d*|"
    r"email|e_?mail|phone|telephone|mobile|cell)($|_)",
    re.IGNORECASE,
)

_CAMEL_ACRONYM_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_LOWER_UPPER_RE = re.compile(r"([a-z0-9])([A-Z])")
_COL_SEP_NORM_RE = re.compile(r"[\s\-./]+")
_MULTI_UNDERSCORE_RE = re.compile(r"_+")


def normalize_pii_column_name(raw_col: Any) -> str:
    """Split camelCase/acronyms and normalize separators to lowercase snake_case."""
    text = str(raw_col).strip()
    text = _CAMEL_ACRONYM_RE.sub(r"\1_\2", text)
    text = _CAMEL_LOWER_UPPER_RE.sub(r"\1_\2", text)
    text = _COL_SEP_NORM_RE.sub("_", text).lower()
    return _MULTI_UNDERSCORE_RE.sub("_", text).strip("_")


def assert_voter_aggregate_pii_clean(
    column_names: Sequence[str],
    *,
    context: str = "table",
) -> None:
    """Fail closed if any output column name matches global or voter-aggregate PII patterns."""
    violations: list[str] = []
    for raw_col in column_names:
        col = str(raw_col).strip()
        norm = normalize_pii_column_name(col)
        if _GLOBAL_PII_BLOCK_RE.search(norm):
            violations.append(f"{col} (global PII block)")
            continue
        if _VOTER_AGG_PII_BLOCK_RE.search(norm):
            violations.append(f"{col} (voter_aggregate PII block)")
    if violations:
        raise ValueError(
            f"Zero-PII guard blocked {context} (voter_aggregate): {', '.join(violations)}"
        )


# ---------------------------------------------------------------------------
# Pure-Stdlib Column Mapping Presets & Minimal YAML/JSON Loader
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ColumnMapping:
    """Flexible snapshot column mapping for L2, Catalist, TargetSmart, or state rolls."""

    voter_id: str
    county_fips: str
    status: str
    status_reason: str | None = None
    age: str | None = None
    birth_year: str | None = None
    dob: str | None = None
    party: str | None = None
    race: str | None = None
    ethnicity: str | None = None
    confidential_ind: str | None = None
    first_name: str | None = None
    last_name: str | None = None
    zip5: str | None = None
    self_reported_race_certified: bool = False
    race_taxonomy_vintage: str = "state_voter_file_legacy"
    county_fips_prefix: str | None = None
    county_code_map: Mapping[str, str] = field(default_factory=dict)
    allow_fips_suffix_padding: bool = True
    status_map: Mapping[str, str] = field(default_factory=dict)
    party_map: Mapping[str, str] = field(default_factory=dict)
    race_map: Mapping[str, str] = field(default_factory=dict)


PRESET_MAPPINGS: dict[str, dict[str, Any]] = {
    "generic": {
        "voter_id": "voter_id",
        "county_fips": "county_fips_2022",
        "status": "registration_status",
        "status_reason": "status_reason",
        "age": "age",
        "birth_year": "birth_year",
        "dob": "dob",
        "party": "party",
        "race": None,
        "ethnicity": None,
        "confidential_ind": "confidential_ind",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
    },
    "l2": {
        "voter_id": "LALVOTERID",
        "county_fips": "County_FIPS",
        "status": "Voters_Active",
        "status_reason": None,
        "age": "Voters_Age",
        "birth_year": None,
        "dob": "Voters_BirthDate",
        "party": "Parties_Description",
        # L2 ethnic fields are modeled, NOT self-reported: omit race by default.
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE", "TRUE": "ACTIVE", "FALSE": "INACTIVE"},
    },
    "catalist": {
        "voter_id": "DWID",
        "county_fips": "COUNTY_FIPS",
        "status": "VOTERSTATUS",
        "status_reason": None,
        "age": "AGE",
        "birth_year": None,
        "dob": "BIRTHDATE",
        "party": "PARTY",
        # Catalist race is modeled unless partner explicitly maps state self-reported race.
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
    },
    "targetsmart": {
        "voter_id": "voterbase_id",
        "county_fips": "county_fips",
        "status": "vb_vf_voter_status",
        "status_reason": None,
        "age": "vb_voterbase_age",
        "birth_year": None,
        "dob": "vb_voterbase_dob",
        "party": "vb_vf_party",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
    },
    "nc_sbe": {
        "voter_id": "ncid",
        "county_fips": "county_fips_2022",
        "status": "status_cd",
        "status_reason": "voter_status_reason_desc",
        "age": "age_at_year_end",
        "birth_year": "birth_year",
        "dob": None,
        "party": "party_cd",
        "race": "race_code",
        "ethnicity": "ethnic_code",
        "confidential_ind": "confidential_ind",
        "self_reported_race_certified": True,
        "race_taxonomy_vintage": "state_voter_file_legacy",
    },
}


def _parse_yaml_scalar(raw: str) -> Any:
    val = raw.strip()
    if not val or val.lower() in {"null", "~", "none"}:
        return None
    if val.lower() == "true":
        return True
    if val.lower() == "false":
        return False
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    if re.fullmatch(r"-?\d+", val):
        return int(val)
    return val


def _strip_yaml_comment(line: str) -> str:
    in_single = False
    in_double = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx]
    return line


def parse_simple_yaml_or_json(text: str) -> dict[str, Any]:
    """Parse JSON or flat/nested YAML mapping files using pure Python stdlib."""
    stripped = text.lstrip()
    if stripped.startswith("{"):
        loaded = json.loads(text)
        if not isinstance(loaded, dict):
            raise ValueError("Mapping file root must be a JSON/YAML object.")
        return loaded

    root: dict[str, Any] = {}
    stack: list[tuple[int, dict[str, Any]]] = [(-1, root)]
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        cleaned = _strip_yaml_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        if "\t" in cleaned[:indent]:
            raise ValueError(f"Tab indentation is unsupported in YAML mapping (line {lineno}).")
        body = cleaned.strip()
        if ":" not in body:
            raise ValueError(f"Malformed YAML mapping line {lineno}: {raw_line!r}")
        key_part, val_part = body.split(":", 1)
        key = str(_parse_yaml_scalar(key_part) or "").strip()
        if not key:
            raise ValueError(f"Empty YAML key at line {lineno}.")
        while len(stack) > 1 and indent <= stack[-1][0]:
            stack.pop()
        parent = stack[-1][1]
        if not val_part.strip():
            child: dict[str, Any] = {}
            parent[key] = child
            stack.append((indent, child))
        else:
            parent[key] = _parse_yaml_scalar(val_part)
    return root


def _load_reggie_presets_module() -> Any | None:
    """Lazily load sibling pure-stdlib ``state_schema_presets`` module if present."""
    try:
        return importlib.import_module("state_schema_presets")
    except ImportError:
        return None


def available_presets() -> list[str]:
    """Return sorted list of built-in vendor + Voteshield/reggie state schema presets."""
    names = set(PRESET_MAPPINGS.keys())
    mod = _load_reggie_presets_module()
    if mod is not None:
        names.update(mod.list_reggie_presets())
    return sorted(names)


def load_column_mapping(
    *,
    preset: str = "generic",
    mapping_file: Path | None = None,
    reggie_config_file: Path | None = None,
) -> ColumnMapping:
    """Resolve column mapping from a built-in/reggie preset and optional YAML/JSON overlay."""
    merged: dict[str, Any]
    if reggie_config_file is not None:
        mod = _load_reggie_presets_module()
        if mod is None:
            raise RuntimeError("state_schema_presets module is required for reggie_config_file.")
        merged = dict(mod.load_reggie_yaml_file(reggie_config_file))
    elif preset in PRESET_MAPPINGS:
        merged = dict(PRESET_MAPPINGS[preset])
    else:
        mod = _load_reggie_presets_module()
        if mod is not None and preset in mod.REGGIE_STATE_PRESETS:
            merged = dict(mod.resolve_state_preset(preset))
        else:
            raise ValueError(f"Unknown preset {preset!r}; choose from {available_presets()}.")
    if mapping_file is not None:
        raw = parse_simple_yaml_or_json(Path(mapping_file).read_text(encoding="utf-8"))
        # Support either flat keys or nested under `columns:` section.
        cols_section = raw.get("columns")
        if isinstance(cols_section, dict):
            merged.update(cols_section)
        for k, v in raw.items():
            if k != "columns":
                merged[k] = v

    for req in ("voter_id", "county_fips", "status"):
        if not merged.get(req):
            raise ValueError(f"Column mapping missing required key {req!r}.")

    raw_county_code_map = merged.get("county_code_map") or {}
    county_code_map: dict[str, str] = {}
    for raw_k, raw_v in raw_county_code_map.items():
        k_norm = str(raw_k).strip().upper()
        if re.fullmatch(r"0+[0-9]+", k_norm):
            k_norm = k_norm.lstrip("0") or "0"
        v_norm = str(raw_v).strip()
        if not re.fullmatch(r"\d{5}", v_norm):
            raise ValueError(
                f"Invalid 5-digit county FIPS target {raw_v!r} for county_code_map[{raw_k!r}]."
            )
        county_code_map[k_norm] = v_norm
    allow_pad = bool(merged.get("allow_fips_suffix_padding", not bool(county_code_map)))

    return ColumnMapping(
        voter_id=str(merged["voter_id"]),
        county_fips=str(merged["county_fips"]),
        status=str(merged["status"]),
        status_reason=str(merged["status_reason"]) if merged.get("status_reason") else None,
        age=str(merged["age"]) if merged.get("age") else None,
        birth_year=str(merged["birth_year"]) if merged.get("birth_year") else None,
        dob=str(merged["dob"]) if merged.get("dob") else None,
        party=str(merged["party"]) if merged.get("party") else None,
        race=str(merged["race"]) if merged.get("race") else None,
        ethnicity=str(merged["ethnicity"]) if merged.get("ethnicity") else None,
        confidential_ind=(
            str(merged["confidential_ind"]) if merged.get("confidential_ind") else None
        ),
        first_name=str(merged["first_name"]) if merged.get("first_name") else None,
        last_name=str(merged["last_name"]) if merged.get("last_name") else None,
        zip5=str(merged["zip5"]) if merged.get("zip5") else None,
        self_reported_race_certified=bool(merged.get("self_reported_race_certified", False)),
        race_taxonomy_vintage=str(merged.get("race_taxonomy_vintage") or "state_voter_file_legacy"),
        county_fips_prefix=(
            str(merged["county_fips_prefix"]).zfill(2)
            if merged.get("county_fips_prefix") is not None
            else None
        ),
        county_code_map=county_code_map,
        allow_fips_suffix_padding=allow_pad,
        status_map={
            str(k).strip().upper(): str(v).strip().upper()
            for k, v in (merged.get("status_map") or {}).items()
        },
        party_map={
            str(k).strip().upper(): str(v).strip().upper()
            for k, v in (merged.get("party_map") or {}).items()
        },
        race_map={
            str(k).strip().upper(): str(v).strip().upper()
            for k, v in (merged.get("race_map") or {}).items()
        },
    )


# ---------------------------------------------------------------------------
# Minimal ODCS v3.2.0 (urn:ddk:odcs:arrow-declaration:3) & Receipt Writers
# ---------------------------------------------------------------------------

_CONCEPT_DEFS: dict[str, dict[str, Any]] = {
    "State_Abbr": {
        "urn": "urn:ddk:geography:concept:state-abbr",
        "kind": "identifier",
        "description": (
            "Two-letter uppercase USPS/ANSI postal abbreviation for a U.S. state, District of "
            "Columbia, territory, or freely associated area, e.g. AL, CT, DC, PR."
        ),
        "pattern": r"^[A-Z]{2}$",
    },
    "county_fips_2022": {
        "urn": "urn:ddk:geography:concept:county-fips-2022",
        "kind": "identifier",
        "description": (
            "Five-digit zero-padded Census 2022+ vintage county, county-equivalent, or "
            "Connecticut Planning Region FIPS GEOID (STATE + COUNTY), e.g. 01001, 09110, 48201."
        ),
        "pattern": r"^[0-9]{5}$",
    },
    "voter_churn_rate": {
        "urn": "urn:ddk:eavs:concept:voter-churn-rate",
        "kind": "attribute",
        "description": "Longitudinal voter-roll transition or removal churn rate share.",
        "pattern": None,
    },
    "race_taxonomy_vintage": {
        "urn": "urn:ddk:eavs:concept:race-taxonomy-vintage",
        "kind": "attribute",
        "description": (
            "Controlled race and ethnicity taxonomy vintage "
            "(omb_1997, omb_2024_spd15, state_voter_file_legacy, bisg_2020_5cat)."
        ),
        "pattern": None,
    },
}


def arrow_type_to_odcs_minimal(pa_type: pa.DataType) -> dict[str, Any]:
    """Map core Arrow scalar types to exact ODCS v3.2.0 arrow-declaration:3 specs."""
    if pa.types.is_string(pa_type):
        return {"logicalType": "string", "physicalType": "Utf8"}
    if pa.types.is_int64(pa_type):
        return {
            "logicalType": "integer",
            "logicalTypeOptions": {"format": "i64"},
            "physicalType": "Int64",
        }
    if pa.types.is_float64(pa_type):
        return {
            "logicalType": "number",
            "logicalTypeOptions": {"format": "f64"},
            "physicalType": "Float64",
        }
    if pa.types.is_boolean(pa_type):
        return {"logicalType": "boolean", "physicalType": "Boolean"}
    raise ValueError(f"Unsupported Arrow type in Partner Kit ODCS emitter: {pa_type!r}")


def build_partner_odcs_contract(
    schema: pa.Schema,
    *,
    dataset_id: str,
    table_name: str,
    primary_key: Sequence[str],
    data_license: str,
    description: str,
    min_cell_k: int = DEFAULT_MIN_CELL_K,
) -> dict[str, Any]:
    """Build a standalone ODCS v3.2.0 DataContract under urn:ddk:odcs:arrow-declaration:3."""
    pk_pos = {k: idx + 1 for idx, k in enumerate(primary_key)}
    properties: list[dict[str, Any]] = []
    for fld in schema:
        prop: dict[str, Any] = {"name": fld.name}
        prop.update(arrow_type_to_odcs_minimal(fld.type))
        prop["required"] = not fld.nullable
        if fld.name in pk_pos:
            prop["primaryKey"] = True
            prop["primaryKeyPosition"] = pk_pos[fld.name]
        if fld.name in _CONCEPT_DEFS:
            cdef = _CONCEPT_DEFS[fld.name]
            if cdef["pattern"] and prop.get("physicalType") == "Utf8":
                opts = dict(prop.get("logicalTypeOptions") or {})
                opts["pattern"] = cdef["pattern"]
                prop["logicalTypeOptions"] = opts
            prop["customProperties"] = [
                {"vendor": "ddk", "property": "concept", "value": cdef["urn"]},
                {"vendor": "ddk", "property": "conceptKind", "value": cdef["kind"]},
                {
                    "vendor": "ddk",
                    "property": "conceptDescription",
                    "value": cdef["description"],
                },
            ]
        properties.append(prop)

    caveats = [
        f"Enforces k >= {min_cell_k} primary + complementary within-stratum and cross-table "
        "cell suppression; zero (0) is kept distinct from suppressed NULL + is_suppressed=true.",
        "Zero voter PII emitted; raw snapshot files never leave partner firewall.",
        "Utah MN2 privacy-tier guardrail excludes confidential/at-risk/protected voters.",
        f"Derived aggregate data license: {data_license} (independent of MIT code license).",
    ]

    return {
        "apiVersion": ODCS_API_VERSION,
        "kind": "DataContract",
        "id": f"urn:eavs-clc:odcs:{dataset_id}",
        "version": ODCS_CONTRACT_VERSION,
        "name": f"eavs_clc {table_name}",
        "status": "active",
        "domain": "eavs_clc",
        "dataProduct": "eavs_clc",
        "description": {
            "purpose": description,
            "usage": "Verify Parquet Arrow schema parity under urn:ddk:odcs:arrow-declaration:3.",
            "limitations": " ".join(caveats),
        },
        "tags": sorted(
            {
                "grain:voter_aggregate",
                "origin:third_party",
                "tier:C",
                "visibility:public",
                "partner_kit",
                f"license:{data_license}",
            }
        ),
        "customProperties": [
            {"vendor": "ddk", "property": "mappingProfile", "value": DDK_ARROW_EXACT_PROFILE},
            {"vendor": "ddk", "property": "observerProfile", "value": DDK_ARROW_OBSERVER_PROFILE},
            {"vendor": "eavs", "property": "origin", "value": "third_party"},
            {"vendor": "eavs", "property": "tier", "value": "C"},
            {"vendor": "eavs", "property": "entity_grain", "value": "voter_aggregate"},
            {"vendor": "eavs", "property": "pii_status", "value": "no_pii_aggregate"},
            {"vendor": "eavs", "property": "visibility", "value": "public"},
            {"vendor": "eavs", "property": "data_license", "value": data_license},
            {"vendor": "eavs", "property": "k_anonymity_threshold", "value": int(min_cell_k)},
            {"vendor": "eavs", "property": "caveats", "value": caveats},
        ],
        "schema": [
            {
                "id": table_name,
                "name": table_name,
                "physicalName": f"{table_name}.parquet",
                "logicalType": "object",
                "physicalType": "parquet",
                "description": description,
                "properties": properties,
                "customProperties": [
                    {"vendor": "ddk", "property": "rowIdentity", "value": list(primary_key)}
                ],
                "relationships": [
                    {
                        "id": f"{table_name}_to_dim_county_2022_county_fips_2022",
                        "type": "foreignKey",
                        "from": f"{table_name}.county_fips_2022",
                        "to": "dim_county_2022.county_fips_2022",
                        "customProperties": [
                            {"vendor": "ddk", "property": "match", "value": "equal"},
                            {"vendor": "ddk", "property": "cardinality", "value": "many_to_one"},
                            {
                                "vendor": "eavs",
                                "property": "description",
                                "value": (
                                    "County foreign key to single-PK dim_county_2022 "
                                    "(5-digit Census 2022 FIPS)."
                                ),
                            },
                        ],
                    }
                ],
            }
        ],
    }


def _file_sha256(path: Path, *, chunk_size: int = 1_048_576) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            buf = fh.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def _write_text_atomic(text: str, dest: Path) -> Path:
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(text)
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
        tmp_path = None
        return target
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def _write_parquet_with_odcs_and_receipt(
    table: pa.Table,
    out_path: Path,
    *,
    dataset_id: str,
    table_name: str,
    primary_key: Sequence[str],
    description: str,
    data_license: str,
    min_cell_k: int,
    raw_sha256: Mapping[str, str],
    extra_meta: Mapping[str, Any],
) -> tuple[Path, Path, Path]:
    """Run PII guard, embed ODCS footer, write ZSTD-3 Parquet + `.odcs.json` + `.sha256.json`."""
    assert_voter_aggregate_pii_clean(table.schema.names, context=table_name)
    contract = build_partner_odcs_contract(
        table.schema,
        dataset_id=dataset_id,
        table_name=table_name,
        primary_key=primary_key,
        data_license=data_license,
        description=description,
        min_cell_k=min_cell_k,
    )
    contract_json = json.dumps(contract, indent=2, ensure_ascii=False) + "\n"
    existing_meta = dict(table.schema.metadata or {})
    existing_meta[b"ddk:mappingProfile"] = DDK_ARROW_EXACT_PROFILE.encode("utf-8")
    existing_meta[b"odcs:apiVersion"] = ODCS_API_VERSION.encode("utf-8")
    existing_meta[b"eavs:data_license"] = data_license.encode("utf-8")
    existing_meta[b"odcs:contract"] = json.dumps(
        contract, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    table_with_meta = table.replace_schema_metadata(existing_meta)

    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
        pq.write_table(
            table_with_meta,
            tmp_path,
            compression="zstd",
            compression_level=3,
            row_group_size=max(table_with_meta.num_rows, 1),
        )
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
        tmp_path = None
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise

    odcs_path = target.with_suffix(".odcs.json")
    _write_text_atomic(contract_json, odcs_path)

    meta = pq.read_metadata(target)
    receipt: dict[str, Any] = {
        "artifact": target.name,
        "col_count": int(meta.num_columns),
        "entity_grain": "voter_aggregate",
        "extra_meta": {
            "data_license": data_license,
            "k_anonymity_threshold": int(min_cell_k),
            "odcs_profile": DDK_ARROW_EXACT_PROFILE,
            "protected_voter_filter_applied": True,
            **dict(extra_meta),
        },
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "parquet_sha256": _file_sha256(target),
        "raw_sha256": dict(raw_sha256),
        "row_count": int(meta.num_rows),
        "size_bytes": int(target.stat().st_size),
        "source_urls": ["partner://offline-local-voter-panel"],
        "tier": "C",
    }
    rec_path = target.with_name(f"{target.name}.sha256.json")
    _write_text_atomic(json.dumps(receipt, indent=2, sort_keys=True) + "\n", rec_path)
    return target, rec_path, odcs_path


# ---------------------------------------------------------------------------
# Fixed-Point Primary + Complementary k >= 11 Multi-Table Suppression Engine
# ---------------------------------------------------------------------------


def _stratum_needs_secondary(
    suppressed_counts: Sequence[int],
    *,
    min_k: int,
) -> bool:
    """Return True if a suppressed set can be recovered or tightly bounded (< min_k).

    Given residual sum ``R = sum(c_i for i in S)`` and ``|S|`` positive suppressed cells
    (each ``c_i >= 1`` because 0 is kept distinct from suppressed), the tightest upper bound
    deducible for any cell in ``S`` is ``R - (|S| - 1)``. We require BOTH ``|S| >= 2``
    (preventing exact subtraction recovery) AND ``R - (|S| - 1) >= min_k`` (preventing
    algebraic proof that every suppressed cell is strictly below ``min_k``).
    """
    n_supp = len(suppressed_counts)
    if n_supp == 0:
        return False
    if n_supp < 2:
        return True
    residual = sum(suppressed_counts)
    return (residual - (n_supp - 1)) < min_k


@dataclass
class SuppressionPlan:
    """Complete multi-table primary + complementary k >= 11 suppression assignments."""

    t1_roles: dict[tuple[str, str, str], str]
    td_roles: dict[str, dict[tuple[str, str, str, str], str]]
    suppressed_county_t0_totals: set[str]
    blackout_t0_counties: set[str] = field(default_factory=set)


def compute_leak_proof_suppression(
    t1_counts: Mapping[tuple[str, str, str], int],
    td_counts: Mapping[str, Mapping[tuple[str, str, str, str], int]],
    county_t0_totals: Mapping[str, int],
    *,
    min_k: int = DEFAULT_MIN_CELL_K,
    protected_t0_counts: Mapping[str, int] | None = None,
) -> SuppressionPlan:
    """Compute fixed-point primary + complementary k >= 11 suppression across all tables.

    Keys:
    - ``t1_counts``: ``(county_fips, cohort_group, status_transition) -> exact_int_count``
    - ``td_counts[dim_name]``: ``(county_fips, cohort_group, dim_val, status_transition) -> count``
    - ``county_t0_totals``: ``county_fips -> total_t0_voters``
    - ``protected_t0_counts``: optional ``county_fips -> excluded_protected_t0_voters`` (strictly
      in-memory; when ``1 <= count < min_k``, ``county_t0_total`` is suppressed so subtraction from
      external public county totals cannot reveal small protected/DV voter counts).

    Guarantees at convergence:
    1. Every cell with ``1 <= count < min_k`` is suppressed (``role="primary"``).
    2. Zero cells (``count == 0``) are NEVER suppressed (cleanly distinct from ``< min_k``).
    3. For every published Table 1 ``(county, cohort_group, transition)`` total, every 2D table
       slice has either 0 suppressed cells or ``>= 2`` suppressed cells with
       ``R - (|S| - 1) >= min_k``.
    4. For every suppressed Table 1 ``(county, cohort_group, transition)``, ALL non-zero cells in
       that slice across every 2D table are also suppressed so no 2D table can leak the hidden
       Table 1 total.
    5. For every county with published ``county_t0_total`` and non-empty hidden ``t0_panel``
       Table 1 transition set ``H``, letting
       ``LB(tk) = max(1, max_{dim} |S_dim(tk)|)`` and ``R_H = sum_{tk in H} count(tk)``,
       enforces ``|H| >= 2`` AND ``R_H - sum_{tk in H} LB(tk) >= min_k - 1``. If unsatisfied,
       suppresses the smallest unsuppressed ``t0_panel`` transition with ``count(tk) - LB(tk) > 0``
       (or suppresses ``county_t0_total`` if none exists), closing both single-dimension and
       multi-dimension cross-table lower-bound differencing attacks.
    6. For every county with ``1 <= n_prot < min_k`` excluded protected voters (Utah MN2),
       suppresses ``county_t0_total`` AND enforces ``|H_reg| >= 1`` and
       ``R_H_reg - sum_{tk in H_reg} LB(tk) >= min_k`` over the registered ``t0_panel``
       sub-cohort (``active_to_*`` + ``inactive_to_*``, excluding ``removed_to_*`` decoys so
       EAVS ``A1a`` external-total differencing is blocked alongside full ``T_public``). When
       no registered ``t0_panel`` transitions exist or full suppression still has slack < ``min_k``,
       adds the county to ``blackout_t0_counties`` so all ``t0_panel`` rows (1D, 2D, and
       pre-seeded zeros) are omitted on disk, preventing row-existence lower-bound leaks.
    """
    if min_k < 2:
        raise ValueError(f"min_k must be >= 2, got {min_k}")

    t1_roles: dict[tuple[str, str, str], str] = {}
    td_roles: dict[str, dict[tuple[str, str, str, str], str]] = {name: {} for name in td_counts}
    suppressed_t0_totals: set[str] = {
        county for county, total in county_t0_totals.items() if total < min_k
    }
    blackout_t0_counties: set[str] = set()
    if protected_t0_counts:
        for county, n_prot in protected_t0_counts.items():
            if 1 <= int(n_prot) < min_k:
                suppressed_t0_totals.add(county)

    # Index non-zero keys for fast deterministic traversal.
    t1_by_county_cohort: dict[tuple[str, str], list[tuple[str, str, str]]] = defaultdict(list)
    for key, cnt in sorted(t1_counts.items()):
        if cnt < 0:
            raise ValueError(f"Negative count {cnt} for {key}")
        if cnt > 0:
            t1_by_county_cohort[(key[0], key[1])].append(key)
            if cnt < min_k:
                t1_roles[key] = "primary"

    td_by_slice: dict[str, dict[tuple[str, str, str], list[tuple[str, str, str, str]]]] = {
        name: defaultdict(list) for name in td_counts
    }

    for dim_name, counts in td_counts.items():
        for key, cnt in sorted(counts.items()):
            if cnt < 0:
                raise ValueError(f"Negative count {cnt} in {dim_name} for {key}")
            if cnt > 0:
                county, cohort, _dim_val, trans = key
                td_by_slice[dim_name][(county, cohort, trans)].append(key)
                if cnt < min_k:
                    td_roles[dim_name][key] = "primary"

    def _mark_t1(key: tuple[str, str, str], role: str) -> bool:
        if key not in t1_roles and t1_counts.get(key, 0) > 0:
            t1_roles[key] = role
            return True
        return False

    def _mark_td(dim_name: str, key: tuple[str, str, str, str], role: str) -> bool:
        if key not in td_roles[dim_name] and td_counts[dim_name].get(key, 0) > 0:
            td_roles[dim_name][key] = role
            return True
        return False

    def _transition_lb(tk: tuple[str, str, str]) -> int:
        return max([1] + [len(td_by_slice[dim_name].get(tk, ())) for dim_name in td_by_slice])

    # Monotone fixed-point iteration.
    changed = True
    while changed:
        changed = False

        # Step 1: Within-slice 2D complementary suppression for published Table 1 cells.
        for dim_name, slice_map in td_by_slice.items():
            counts = td_counts[dim_name]
            roles = td_roles[dim_name]
            for t1_key, slice_keys in slice_map.items():
                if t1_key in t1_roles:
                    continue
                supp_vals = [counts[k] for k in slice_keys if k in roles]
                if not _stratum_needs_secondary(supp_vals, min_k=min_k):
                    continue
                unsupp = sorted(
                    (k for k in slice_keys if k not in roles),
                    key=lambda k: (counts[k], k),
                )
                for cand in unsupp:
                    if not _stratum_needs_secondary(supp_vals, min_k=min_k):
                        break
                    if _mark_td(dim_name, cand, "secondary_slice"):
                        supp_vals.append(counts[cand])
                        changed = True
                # If even suppressing the entire slice cannot achieve slack >= min_k against
                # Table 1's slice marginal, back-suppress the Table 1 cell itself!
                if _stratum_needs_secondary(supp_vals, min_k=min_k):
                    if _mark_t1(t1_key, "secondary_cross_table"):
                        changed = True

        # Step 2: Table 1 complementary suppression within every (county, cohort_group).
        for (county, cohort), grp_keys in t1_by_county_cohort.items():
            supp_vals = [t1_counts[k] for k in grp_keys if k in t1_roles]
            if not _stratum_needs_secondary(supp_vals, min_k=min_k):
                continue
            unsupp = sorted(
                (k for k in grp_keys if k not in t1_roles),
                key=lambda k: (t1_counts[k], k),
            )
            for cand in unsupp:
                if not _stratum_needs_secondary(supp_vals, min_k=min_k):
                    break
                if _mark_t1(cand, "secondary_county"):
                    supp_vals.append(t1_counts[cand])
                    changed = True
            if cohort == "t0_panel" and _stratum_needs_secondary(supp_vals, min_k=min_k):
                if county not in suppressed_t0_totals:
                    suppressed_t0_totals.add(county)
                    changed = True

        # Step 3: Propagate every Table 1 suppression to ALL 2D tables so no 2D table can
        # sum up a slice and reconstruct the hidden Table 1 total.
        for t1_key in list(t1_roles.keys()):
            for dim_name, slice_map in td_by_slice.items():
                for sk in slice_map.get(t1_key, ()):
                    if _mark_td(dim_name, sk, "secondary_cross_table"):
                        changed = True

        # Step 4: Exact hidden-transition joint slack invariant across ALL 2D dimensions.
        # For every county with published county_t0_total and hidden t0_panel transitions H,
        # enforce |H| >= 2 AND R_H - sum(LB(tk) for tk in H) >= min_k - 1, where
        # LB(tk) = max(1, max_{dim} len(td_by_slice[dim].get(tk, []))).
        for county in sorted(county_t0_totals.keys()):
            if county in suppressed_t0_totals:
                continue
            grp_keys = t1_by_county_cohort.get((county, "t0_panel"), ())
            hidden = [tk for tk in grp_keys if tk in t1_roles]
            if not hidden:
                continue
            r_h = sum(t1_counts[tk] for tk in hidden)
            sum_lb = sum(_transition_lb(tk) for tk in hidden)
            while len(hidden) < 2 or (r_h - sum_lb) < (min_k - 1):
                cands = sorted(
                    (
                        tk
                        for tk in grp_keys
                        if tk not in t1_roles and (t1_counts[tk] - _transition_lb(tk)) > 0
                    ),
                    key=lambda tk: (t1_counts[tk], tk),
                )
                if not cands:
                    suppressed_t0_totals.add(county)
                    changed = True
                    break
                pick = cands[0]
                if _mark_t1(pick, "secondary_county"):
                    hidden.append(pick)
                    r_h += t1_counts[pick]
                    sum_lb += _transition_lb(pick)
                    changed = True
                else:
                    break

        # Step 4b: Utah MN2 external-total & EAVS A1a registered sub-cohort differencing shield.
        # When 1 <= n_prot < min_k, an adversary with external public total T_public OR EAVS A1a
        # registered total T_reg (active + inactive, excluding historical REMOVED rows) observes
        # R_reg_ext = T_reg - pub_sum_reg = r_h_reg + n_prot_reg, yielding upper bound
        # n_prot_reg <= n_prot_reg + (r_h_reg - sum_lb_reg). Enforce len(hidden_reg) >= 1 AND
        # (r_h_reg - sum_lb_reg) >= min_k over registered transitions (active_to_* + inactive_to_*).
        # If no registered transitions exist or full suppression still has slack < min_k, add the
        # county to blackout_t0_counties so all t0_panel rows (1D + 2D + pre-seeded zeros) are
        # omitted on disk, preventing row-existence lower-bound leaks.
        if protected_t0_counts:
            for county in sorted(protected_t0_counts.keys()):
                n_prot = int(protected_t0_counts.get(county, 0))
                if not (1 <= n_prot < min_k):
                    continue
                if county in blackout_t0_counties:
                    continue
                grp_keys = t1_by_county_cohort.get((county, "t0_panel"), ())
                reg_keys = [
                    tk for tk in grp_keys if tk[2].startswith(("active_to_", "inactive_to_"))
                ]
                if not reg_keys:
                    blackout_t0_counties.add(county)
                    for tk in grp_keys:
                        if _mark_t1(tk, "secondary_protected_margin"):
                            changed = True
                    continue
                hidden_reg = [tk for tk in reg_keys if tk in t1_roles]
                r_h_reg = sum(t1_counts[tk] for tk in hidden_reg)
                sum_lb_reg = sum(_transition_lb(tk) for tk in hidden_reg)
                while len(hidden_reg) == 0 or (r_h_reg - sum_lb_reg) < min_k:
                    cands = sorted(
                        (
                            tk
                            for tk in reg_keys
                            if tk not in t1_roles and (t1_counts[tk] - _transition_lb(tk)) > 0
                        ),
                        key=lambda tk: (t1_counts[tk], tk),
                    )
                    if not cands:
                        # Cannot guarantee registered slack >= min_k: omit all t0_panel rows
                        # (1D + 2D + zeros) so sum_lb == 0 and no existence-oracle leak occurs.
                        blackout_t0_counties.add(county)
                        for tk in grp_keys:
                            if _mark_t1(tk, "secondary_protected_margin"):
                                changed = True
                        break
                    pick = cands[0]
                    if _mark_t1(pick, "secondary_protected_margin"):
                        hidden_reg.append(pick)
                        r_h_reg += t1_counts[pick]
                        sum_lb_reg += _transition_lb(pick)
                        changed = True
                    else:
                        break

    return SuppressionPlan(
        t1_roles=t1_roles,
        td_roles=td_roles,
        suppressed_county_t0_totals=suppressed_t0_totals,
        blackout_t0_counties=blackout_t0_counties,
    )


# ---------------------------------------------------------------------------
# DuckDB Snapshot Ingestion & Transition Normalization (Offline Only)
# ---------------------------------------------------------------------------


def _validate_local_snapshot_path(path: str | Path, *, label: str) -> Path:
    raw = str(path).strip()
    if _REMOTE_URI_RE.match(raw):
        raise ValueError(
            f"Partner Kit forbids remote/network URIs ({label}={raw!r}); "
            "pass a local file path inside your firewall."
        )
    resolved = Path(raw).expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"Missing local {label} snapshot file: {resolved}")
    return resolved


def _quote_ident(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _sql_literal(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _duckdb_read_expr(path: Path) -> str:
    ext = path.suffix.lower()
    lit = _sql_literal(str(path))
    if ext in {".parquet", ".pq"}:
        return f"read_parquet({lit})"
    if ext in {".tsv", ".tab"}:
        return f"read_csv_auto({lit}, delim='\\t', all_varchar=true, header=true)"
    return f"read_csv_auto({lit}, all_varchar=true, header=true)"


def _normalize_status_sql(col_expr: str, custom_map: Mapping[str, str]) -> str:
    norm = f"UPPER(TRIM(COALESCE(CAST({col_expr} AS VARCHAR), '')))"
    clauses: list[str] = []
    for k, v in custom_map.items():
        clauses.append(f"WHEN {norm} = {_sql_literal(k)} THEN {_sql_literal(v)}")
    clauses.extend(
        [
            f"WHEN {norm} IN ('A', 'ACT', 'ACTIVE', 'REGISTERED', 'V', 'VERIFIED') THEN 'ACTIVE'",
            (
                f"WHEN {norm} IN ('I', 'INACT', 'INACTIVE', 'S', 'SUSPENDED', "
                "'CONFIRMATION') THEN 'INACTIVE'"
            ),
            (
                f"WHEN {norm} IN ('R', 'REM', 'REMOVED', 'C', 'CANCELLED', 'CANCELED', "
                "'P', 'PURGED', 'D', 'DELETED') THEN 'REMOVED'"
            ),
            "ELSE 'OTHER'",
        ]
    )
    return "CASE " + " ".join(clauses) + " END"


def _normalize_party_sql(col_expr: str | None, custom_map: Mapping[str, str]) -> str:
    if col_expr is None:
        return "'UNK'"
    norm = f"UPPER(TRIM(COALESCE(CAST({col_expr} AS VARCHAR), '')))"
    clauses: list[str] = []
    for k, v in custom_map.items():
        clauses.append(f"WHEN {norm} = {_sql_literal(k)} THEN {_sql_literal(v)}")
    clauses.extend(
        [
            f"WHEN {norm} IN ('D', 'DEM', 'DEMOCRAT', 'DEMOCRATIC', 'DEMOCRATIC PARTY') THEN 'DEM'",
            f"WHEN {norm} IN ('R', 'REP', 'REPUBLICAN', 'REPUBLICAN PARTY', 'GOP') THEN 'REP'",
            (
                f"WHEN {norm} IN ('U', 'UNA', 'UNAFFILIATED', 'NPA', 'NO PARTY', "
                "'NO PARTY AFFILIATION', 'IND', 'INDEPENDENT', 'DTS', 'DECLINE TO STATE', "
                "'UNENROLLED', 'NONE', 'NON-PARTISAN', 'NONPARTISAN') THEN 'UNA'"
            ),
            f"WHEN {norm} = '' THEN 'UNK'",
            "ELSE 'OTH'",
        ]
    )
    return "CASE " + " ".join(clauses) + " END"


def _normalize_race_sql(
    race_expr: str | None,
    eth_expr: str | None,
    custom_map: Mapping[str, str],
) -> str:
    if race_expr is None:
        return "CAST(NULL AS VARCHAR)"
    r_norm = f"UPPER(TRIM(COALESCE(CAST({race_expr} AS VARCHAR), '')))"
    e_norm = (
        f"UPPER(TRIM(COALESCE(CAST({eth_expr} AS VARCHAR), '')))" if eth_expr is not None else "''"
    )
    clauses: list[str] = [
        (
            f"WHEN {e_norm} IN ('HL', 'H', 'HISP', 'HISPANIC', "
            "'HISPANIC OR LATINO', 'LATINO') THEN 'HISPANIC'"
        ),
    ]
    for k, v in custom_map.items():
        clauses.append(f"WHEN {r_norm} = {_sql_literal(k)} THEN {_sql_literal(v)}")
    clauses.extend(
        [
            f"WHEN {r_norm} IN ('H', 'HL', 'HISP', 'HISPANIC', 'LATINO') THEN 'HISPANIC'",
            f"WHEN {r_norm} IN ('W', 'WH', 'WHITE', 'CAUCASIAN') THEN 'WHITE'",
            (
                f"WHEN {r_norm} IN ('B', 'BL', 'BLACK', 'AFRICAN AMERICAN', "
                "'BLACK OR AFRICAN AMERICAN') THEN 'BLACK'"
            ),
            (
                f"WHEN {r_norm} IN ('A', 'AS', 'ASIAN', 'API', 'ASIAN/PACIFIC ISLANDER', "
                "'P', 'PI', 'PACIFIC ISLANDER', 'NHPI') THEN 'ASIAN_PI'"
            ),
            (
                f"WHEN {r_norm} IN ('I', 'AI', 'AIAN', 'NATIVE AMERICAN', "
                "'AMERICAN INDIAN', 'AMERICAN INDIAN OR ALASKA NATIVE') THEN 'AIAN'"
            ),
            (
                f"WHEN {r_norm} IN ('M', 'MULTI', 'MULTIRACIAL', 'TWO OR MORE', '2+') "
                "THEN 'MULTIRACIAL'"
            ),
            (
                f"WHEN {r_norm} IN ('', 'U', 'UN', 'UND', 'UNDESIGNATED', 'UNKNOWN', "
                "'UNK', 'NA', 'N/A') THEN 'UNKNOWN'"
            ),
            "ELSE 'OTHER'",
        ]
    )
    return "CASE " + " ".join(clauses) + " END"


def _normalize_age_band_sql(
    *,
    age_expr: str | None,
    birth_year_expr: str | None,
    dob_expr: str | None,
    ref_year: int,
) -> str:
    age_candidates: list[str] = []
    if age_expr is not None:
        age_candidates.append(f"TRY_CAST(TRIM(CAST({age_expr} AS VARCHAR)) AS INTEGER)")
    if birth_year_expr is not None:
        age_candidates.append(
            f"({ref_year} - TRY_CAST(SUBSTR(TRIM(CAST({birth_year_expr} AS VARCHAR)), 1, 4) "
            "AS INTEGER))"
        )
    if dob_expr is not None:
        age_candidates.append(
            f"({ref_year} - COALESCE("
            f"EXTRACT(YEAR FROM TRY_CAST(TRIM(CAST({dob_expr} AS VARCHAR)) AS DATE)), "
            f"TRY_CAST(REGEXP_EXTRACT(TRIM(CAST({dob_expr} AS VARCHAR)), "
            "'((?:19|20)\\d{2})', 1) AS INTEGER)"
            f"))"
        )
    if not age_candidates:
        return "'UNKNOWN'"
    age_int = f"COALESCE({', '.join(age_candidates)})"
    return (
        "CASE "
        f"WHEN {age_int} IS NULL OR {age_int} < 18 OR {age_int} > 120 THEN 'UNKNOWN' "
        f"WHEN {age_int} < 20 THEN '18-19' "
        f"WHEN {age_int} >= 85 THEN '85+' "
        f"ELSE CAST((CAST({age_int} AS INTEGER) // 5) * 5 AS VARCHAR) || '-' || "
        f"CAST(((CAST({age_int} AS INTEGER) // 5) * 5) + 4 AS VARCHAR) "
        "END"
    )


def _normalize_county_fips_sql(
    col_expr: str,
    prefix: str | None,
    county_code_map: Mapping[str, str] | None = None,
    allow_fips_suffix_padding: bool = True,
) -> str:
    raw_tok = f"UPPER(TRIM(REGEXP_REPLACE(COALESCE(CAST({col_expr} AS VARCHAR), ''), '\\.0$', '')))"
    if county_code_map:
        # Normalize SOS numeric codes (strip leading zeros) and county names (strip ' COUNTY')
        # into a single lookup expression checked via O(1) SQL CASE switch.
        norm_key = (
            "CASE "
            f"WHEN regexp_matches({raw_tok}, '^[0-9]{{1,4}}$') "
            f"THEN COALESCE(NULLIF(LTRIM({raw_tok}, '0'), ''), '0') "
            f"ELSE TRIM(REGEXP_REPLACE({raw_tok}, '\\s+COUNTY$', '')) "
            "END"
        )
        when_clauses = " ".join(
            f"WHEN {_sql_literal(k)} THEN {_sql_literal(v)}"
            for k, v in sorted(county_code_map.items())
        )
        mapped = f"(CASE {norm_key} {when_clauses} ELSE NULL END)"
        if prefix is not None:
            p = _sql_literal(prefix)
            return (
                "COALESCE("
                f"{mapped}, "
                "CASE "
                f"WHEN regexp_matches({raw_tok}, '^[0-9]{{5}}$') "
                f"AND SUBSTR({raw_tok}, 1, 2) = {p} THEN {raw_tok} "
                f"WHEN regexp_matches({raw_tok}, '^[0-9]{{10}}$') "
                f"AND SUBSTR({raw_tok}, 1, 2) = {p} THEN SUBSTR({raw_tok}, 1, 5) "
                "ELSE NULL END)"
            )
        return (
            "COALESCE("
            f"{mapped}, "
            "CASE "
            f"WHEN regexp_matches({raw_tok}, '^[0-9]{{5}}$') THEN {raw_tok} "
            f"WHEN regexp_matches({raw_tok}, '^[0-9]{{10}}$') THEN SUBSTR({raw_tok}, 1, 5) "
            "ELSE NULL END)"
        )

    if not allow_fips_suffix_padding:
        # Strict fail-closed mode: accept ONLY canonical 5-digit (or 10-digit EAVS) FIPS.
        # Never fabricate FIPS from raw 1..N SOS sequential county codes.
        if prefix is not None:
            p = _sql_literal(prefix)
            return (
                "CASE "
                f"WHEN regexp_matches({raw_tok}, '^[0-9]{{5}}$') "
                f"AND SUBSTR({raw_tok}, 1, 2) = {p} THEN {raw_tok} "
                f"WHEN regexp_matches({raw_tok}, '^[0-9]{{10}}$') "
                f"AND SUBSTR({raw_tok}, 1, 2) = {p} THEN SUBSTR({raw_tok}, 1, 5) "
                "ELSE NULL END"
            )
        return (
            "CASE "
            f"WHEN regexp_matches({raw_tok}, '^[0-9]{{5}}$') THEN {raw_tok} "
            f"WHEN regexp_matches({raw_tok}, '^[0-9]{{10}}$') THEN SUBSTR({raw_tok}, 1, 5) "
            "ELSE NULL END"
        )

    digits = (
        f"REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(CAST({col_expr} AS VARCHAR), '')), "
        r"'\.0$', ''), '[^0-9]', '', 'g')"
    )
    if prefix is not None:
        p = _sql_literal(prefix)
        return (
            "CASE "
            f"WHEN LENGTH({digits}) = 5 THEN {digits} "
            f"WHEN LENGTH({digits}) BETWEEN 1 AND 3 THEN {p} || LPAD({digits}, 3, '0') "
            f"WHEN LENGTH({digits}) = 10 THEN SUBSTR({digits}, 1, 5) "
            "ELSE NULL END"
        )
    return (
        "CASE "
        f"WHEN LENGTH({digits}) BETWEEN 4 AND 5 THEN LPAD({digits}, 5, '0') "
        f"WHEN LENGTH({digits}) = 10 THEN SUBSTR({digits}, 1, 5) "
        "ELSE NULL END"
    )


def _protected_filter_sql(
    conf_expr: str | None,
    reason_expr: str | None,
    status_expr: str | None = None,
) -> str:
    checks: list[str] = []
    if conf_expr is not None:
        c_norm = f"UPPER(TRIM(COALESCE(CAST({conf_expr} AS VARCHAR), '')))"
        checks.append(f"{c_norm} IN ('Y', 'YES', '1', 'TRUE', 'T', 'CONFIDENTIAL')")
    for txt_expr in (reason_expr, status_expr):
        if txt_expr is not None:
            r_norm = f"LOWER(TRIM(COALESCE(CAST({txt_expr} AS VARCHAR), '')))"
            for tok in PROTECTED_REASON_TOKENS:
                checks.append(f"CONTAINS({r_norm}, {_sql_literal(tok)})")
    if not checks:
        return "FALSE"
    return "(" + " OR ".join(checks) + ")"


def _resolve_optional_col(available: set[str], name: str | None) -> str | None:
    if name is None:
        return None
    if name in available:
        return _quote_ident(name)
    low_map = {c.lower(): c for c in available}
    if name.lower() in low_map:
        return _quote_ident(low_map[name.lower()])
    return None


def _resolve_required_col(available: set[str], name: str, *, label: str) -> str:
    found = _resolve_optional_col(available, name)
    if found is None:
        raise ValueError(
            f"Required mapped column {name!r} missing from {label} snapshot; "
            f"available columns: {sorted(available)}"
        )
    return found


ALLOWED_LINKAGE_ENGINES: frozenset[str] = frozenset({"exact", "splink", "fellegi_sunter_duckdb"})


@dataclass(frozen=True)
class PartnerExportResult:
    """Summary of generated zero-PII partner churn Parquets, receipts, and ODCS contracts."""

    output_dir: Path
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]
    suppressed_counts: dict[str, int]
    race_table_emitted: bool
    data_license: str
    linkage_engine: str = "exact"
    effective_linkage_backend: str = "exact_voter_key"


def _extract_birth_year_sql(
    *,
    birth_year_expr: str | None,
    dob_expr: str | None,
    age_expr: str | None,
    ref_year: int,
) -> str:
    cands: list[str] = []
    if birth_year_expr is not None:
        cands.append(f"TRY_CAST(SUBSTR(TRIM(CAST({birth_year_expr} AS VARCHAR)), 1, 4) AS INTEGER)")
    if dob_expr is not None:
        cands.append(
            "COALESCE("
            f"EXTRACT(YEAR FROM TRY_CAST(TRIM(CAST({dob_expr} AS VARCHAR)) AS DATE))::INTEGER, "
            "TRY_CAST(REGEXP_EXTRACT("
            f"TRIM(CAST({dob_expr} AS VARCHAR)), '((?:19|20)\\d{{2}})', 1) AS INTEGER)"
            ")"
        )
    if age_expr is not None:
        cands.append(f"({ref_year} - TRY_CAST(TRIM(CAST({age_expr} AS VARCHAR)) AS INTEGER))")
    if not cands:
        return "CAST(NULL AS INTEGER)"
    return f"COALESCE({', '.join(cands)})"


def export_partner_churn(
    snapshot_t0: str | Path,
    snapshot_t1: str | Path,
    output_dir: str | Path,
    *,
    state_abbr: str,
    t0_date: str,
    t1_date: str,
    mapping: ColumnMapping | None = None,
    preset: str = "generic",
    mapping_file: Path | None = None,
    reggie_config_file: Path | None = None,
    min_cell_k: int = DEFAULT_MIN_CELL_K,
    data_license: str = "CC-BY-NC-4.0",
    allow_self_reported_race: bool = False,
    linkage_engine: str = "exact",
    splink_match_threshold: float = 0.90,
    splink_allow_duckdb_fallback: bool = False,
) -> PartnerExportResult:
    """Compute leak-proof k >= 11 county churn Parquets from two local voter snapshots."""
    st = str(state_abbr).strip().upper()
    if not _STATE_ABBR_RE.match(st):
        raise ValueError(f"Invalid state_abbr {state_abbr!r}; expected 2-letter uppercase code.")
    if not _ISO_DATE_RE.match(t0_date) or not _ISO_DATE_RE.match(t1_date):
        raise ValueError("t0_date and t1_date must be ISO YYYY-MM-DD strings.")
    if t1_date < t0_date:
        raise ValueError(f"t1_date ({t1_date}) must be >= t0_date ({t0_date}).")
    if data_license not in ALLOWED_DATA_LICENSES:
        raise ValueError(
            f"Unsupported data_license {data_license!r}; "
            f"choose from {sorted(ALLOWED_DATA_LICENSES)}."
        )
    if min_cell_k < 11:
        raise ValueError(
            f"Partner Kit enforces minimum cell threshold k >= 11 (got min_cell_k={min_cell_k})."
        )
    if linkage_engine not in ALLOWED_LINKAGE_ENGINES:
        raise ValueError(
            f"Unsupported linkage_engine {linkage_engine!r}; "
            f"choose from {sorted(ALLOWED_LINKAGE_ENGINES)}."
        )

    p_t0 = _validate_local_snapshot_path(snapshot_t0, label="snapshot_t0")
    p_t1 = _validate_local_snapshot_path(snapshot_t1, label="snapshot_t1")
    col_map = mapping or load_column_mapping(
        preset=preset,
        mapping_file=mapping_file,
        reggie_config_file=reggie_config_file,
    )

    raw_hashes = {
        f"t0_{p_t0.name}": _file_sha256(p_t0),
        f"t1_{p_t1.name}": _file_sha256(p_t1),
    }

    t0_year = int(t0_date[:4])
    t1_year = int(t1_date[:4])
    use_probabilistic = linkage_engine in {"splink", "fellegi_sunter_duckdb"}
    effective_backend = "exact_voter_key"

    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TEMP VIEW raw_t0 AS SELECT * FROM " + _duckdb_read_expr(p_t0))
        con.execute("CREATE TEMP VIEW raw_t1 AS SELECT * FROM " + _duckdb_read_expr(p_t1))

        cols_t0 = {r[0] for r in con.execute("DESCRIBE raw_t0").fetchall()}
        cols_t1 = {r[0] for r in con.execute("DESCRIBE raw_t1").fetchall()}

        def _build_norm_sql(view: str, cols: set[str], ref_yr: int, label: str) -> str:
            vid = _resolve_required_col(cols, col_map.voter_id, label=label)
            cfips = _resolve_required_col(cols, col_map.county_fips, label=label)
            status = _resolve_required_col(cols, col_map.status, label=label)
            reason = _resolve_optional_col(cols, col_map.status_reason)
            age_c = _resolve_optional_col(cols, col_map.age)
            byr_c = _resolve_optional_col(cols, col_map.birth_year)
            dob_c = _resolve_optional_col(cols, col_map.dob)
            party_c = _resolve_optional_col(cols, col_map.party)
            race_c = _resolve_optional_col(cols, col_map.race)
            eth_c = _resolve_optional_col(cols, col_map.ethnicity)
            conf_c = _resolve_optional_col(cols, col_map.confidential_ind)

            vid_norm = f"UPPER(TRIM(COALESCE(CAST({vid} AS VARCHAR), '')))"
            fips_sql = _normalize_county_fips_sql(
                cfips,
                col_map.county_fips_prefix,
                county_code_map=col_map.county_code_map,
                allow_fips_suffix_padding=col_map.allow_fips_suffix_padding,
            )
            stat_sql = _normalize_status_sql(status, col_map.status_map)
            age_sql = _normalize_age_band_sql(
                age_expr=age_c, birth_year_expr=byr_c, dob_expr=dob_c, ref_year=ref_yr
            )
            party_sql = _normalize_party_sql(party_c, col_map.party_map)
            race_sql = _normalize_race_sql(race_c, eth_c, col_map.race_map)
            prot_sql = _protected_filter_sql(conf_c, reason, status)

            extra_prob_cols = ""
            if use_probabilistic:
                fn_c = _resolve_optional_col(cols, col_map.first_name) or _resolve_optional_col(
                    cols, "first_name"
                )
                ln_c = _resolve_optional_col(cols, col_map.last_name) or _resolve_optional_col(
                    cols, "last_name"
                )
                zp_c = _resolve_optional_col(cols, col_map.zip5) or _resolve_optional_col(
                    cols, "zip_code"
                )
                fn_sql = (
                    f"REGEXP_REPLACE(UPPER(TRIM(COALESCE(CAST({fn_c} AS VARCHAR), ''))), "
                    "'[^A-Z0-9 ]', '', 'g')"
                    if fn_c is not None
                    else "''"
                )
                ln_sql = (
                    f"REGEXP_REPLACE(UPPER(TRIM(COALESCE(CAST({ln_c} AS VARCHAR), ''))), "
                    "'[^A-Z0-9 ]', '', 'g')"
                    if ln_c is not None
                    else "''"
                )
                by_sql = _extract_birth_year_sql(
                    birth_year_expr=byr_c, dob_expr=dob_c, age_expr=age_c, ref_year=ref_yr
                )
                zp_sql = (
                    f"SUBSTR(REGEXP_REPLACE(COALESCE(CAST({zp_c} AS VARCHAR), ''), "
                    "'[^0-9]', '', 'g'), 1, 5)"
                    if zp_c is not None
                    else "''"
                )
                extra_prob_cols = (
                    f",\n                    ROW_NUMBER() OVER (ORDER BY {vid_norm})::BIGINT"
                    " AS row_uid"
                    f",\n                    {fn_sql} AS first_name_norm"
                    f",\n                    {ln_sql} AS last_name_norm"
                    f",\n                    {by_sql} AS birth_year_int"
                    f",\n                    {zp_sql} AS zip5_norm"
                )

            return f"""
                SELECT
                    {vid_norm} AS voter_key,
                    {fips_sql} AS county_fips_2022,
                    {stat_sql} AS norm_status,
                    {age_sql} AS age_band_5yr,
                    {party_sql} AS party_bucket,
                    {race_sql} AS self_reported_race,
                    BOOL_OR({prot_sql}) OVER (
                        PARTITION BY {vid_norm}
                    ) AS is_protected{extra_prob_cols}
                FROM {view}
                WHERE {vid_norm} <> ''
                QUALIFY ROW_NUMBER() OVER (PARTITION BY {vid_norm} ORDER BY {stat_sql}) = 1
            """

        con.execute(
            "CREATE TEMP TABLE norm_t0 AS " + _build_norm_sql("raw_t0", cols_t0, t0_year, "t0")
        )
        con.execute(
            "CREATE TEMP TABLE norm_t1 AS " + _build_norm_sql("raw_t1", cols_t1, t1_year, "t1")
        )

        # Fail closed on malformed county FIPS on non-protected rows.
        bad_fips = con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT county_fips_2022 FROM norm_t0 WHERE NOT is_protected
                UNION ALL
                SELECT county_fips_2022 FROM norm_t1 WHERE NOT is_protected
            ) WHERE county_fips_2022 IS NULL OR NOT regexp_matches(county_fips_2022, '^[0-9]{5}$')
            """
        ).fetchone()[0]
        if bad_fips:
            raise ValueError(
                f"Detected {bad_fips} row(s) with malformed or missing 5-digit county_fips_2022."
            )

        if use_probabilistic:
            splink_mod = importlib.import_module("splink_linkage")
            link_summary = splink_mod.build_probabilistic_link_table(
                con,
                linkage_engine=linkage_engine,
                match_threshold=splink_match_threshold,
                allow_duckdb_fallback=splink_allow_duckdb_fallback,
            )
            effective_backend = link_summary.effective_backend

            prot_t0_rows = con.execute(
                """
                SELECT
                    t0.county_fips_2022,
                    COUNT(*)::BIGINT
                FROM norm_t0 t0
                LEFT JOIN resolved_links lk ON t0.row_uid = lk.t0_uid
                LEFT JOIN norm_t1 t1 ON lk.t1_uid = t1.row_uid
                WHERE (COALESCE(t0.is_protected, FALSE) OR COALESCE(t1.is_protected, FALSE))
                  AND t0.county_fips_2022 IS NOT NULL
                GROUP BY 1
                """
            ).fetchall()
            protected_t0_counts: dict[str, int] = {str(c): int(n) for c, n in prot_t0_rows}

            con.execute(
                """
                CREATE TEMP TABLE panel_transitions AS
                WITH joined AS (
                    SELECT
                        COALESCE(t0.county_fips_2022, t1.county_fips_2022) AS county_fips_2022,
                        't0_panel' AS cohort_group,
                        CASE
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'ACTIVE'
                                THEN 'active_to_active'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'INACTIVE'
                                THEN 'active_to_inactive'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'REMOVED'
                                THEN 'active_to_removed'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.row_uid IS NULL
                                THEN 'active_to_dropped_from_file'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'ACTIVE'
                                THEN 'inactive_to_active'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'INACTIVE'
                                THEN 'inactive_to_inactive'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'REMOVED'
                                THEN 'inactive_to_removed'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.row_uid IS NULL
                                THEN 'inactive_to_dropped_from_file'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'ACTIVE'
                                THEN 'removed_to_active'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'INACTIVE'
                                THEN 'removed_to_inactive'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'REMOVED'
                                THEN 'removed_to_removed'
                            WHEN t0.norm_status = 'REMOVED' AND t1.row_uid IS NULL
                                THEN 'removed_to_dropped_from_file'
                            ELSE 'other_transition'
                        END AS status_transition,
                        COALESCE(t0.age_band_5yr, t1.age_band_5yr, 'UNKNOWN') AS age_band_5yr,
                        COALESCE(t0.party_bucket, t1.party_bucket, 'UNK') AS party_bucket,
                        COALESCE(
                            t0.self_reported_race, t1.self_reported_race
                        ) AS self_reported_race,
                        COALESCE(t0.is_protected, FALSE)
                            OR COALESCE(t1.is_protected, FALSE) AS is_protected
                    FROM norm_t0 t0
                    LEFT JOIN resolved_links lk ON t0.row_uid = lk.t0_uid
                    LEFT JOIN norm_t1 t1 ON lk.t1_uid = t1.row_uid
                    UNION ALL
                    SELECT
                        t1.county_fips_2022,
                        't1_entrants' AS cohort_group,
                        CASE
                            WHEN t1.norm_status = 'ACTIVE' THEN 'new_active'
                            WHEN t1.norm_status = 'INACTIVE' THEN 'new_inactive'
                            WHEN t1.norm_status = 'REMOVED' THEN 'new_removed'
                            ELSE 'new_other'
                        END AS status_transition,
                        COALESCE(t1.age_band_5yr, 'UNKNOWN') AS age_band_5yr,
                        COALESCE(t1.party_bucket, 'UNK') AS party_bucket,
                        t1.self_reported_race AS self_reported_race,
                        COALESCE(t1.is_protected, FALSE) AS is_protected
                    FROM norm_t1 t1
                    LEFT JOIN resolved_links lk ON t1.row_uid = lk.t1_uid
                    WHERE lk.t1_uid IS NULL
                )
                SELECT
                    county_fips_2022,
                    cohort_group,
                    status_transition,
                    age_band_5yr,
                    party_bucket,
                    self_reported_race
                FROM joined
                WHERE NOT is_protected
                """
            )
            con.execute("DROP TABLE IF EXISTS resolved_links")
        else:
            # Track in-memory protected t0 voter counts per county (NEVER emitted to disk/receipts)
            # so county_t0_total is suppressed whenever 1 <= n_protected_t0 < min_cell_k.
            prot_t0_rows = con.execute(
                """
                SELECT
                    t0.county_fips_2022,
                    COUNT(*)::BIGINT
                FROM norm_t0 t0
                LEFT JOIN norm_t1 t1 ON t0.voter_key = t1.voter_key
                WHERE (COALESCE(t0.is_protected, FALSE) OR COALESCE(t1.is_protected, FALSE))
                  AND t0.county_fips_2022 IS NOT NULL
                GROUP BY 1
                """
            ).fetchall()
            protected_t0_counts = {str(c): int(n) for c, n in prot_t0_rows}

            # Drop any voter flagged protected/at-risk/confidential in EITHER snapshot (MN2).
            con.execute(
                """
                CREATE TEMP TABLE panel_transitions AS
                WITH joined AS (
                    SELECT
                        COALESCE(t0.county_fips_2022, t1.county_fips_2022) AS county_fips_2022,
                        CASE
                            WHEN t0.voter_key IS NOT NULL THEN 't0_panel'
                            ELSE 't1_entrants'
                        END AS cohort_group,
                        CASE
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'ACTIVE'
                                THEN 'active_to_active'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'INACTIVE'
                                THEN 'active_to_inactive'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.norm_status = 'REMOVED'
                                THEN 'active_to_removed'
                            WHEN t0.norm_status = 'ACTIVE' AND t1.voter_key IS NULL
                                THEN 'active_to_dropped_from_file'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'ACTIVE'
                                THEN 'inactive_to_active'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'INACTIVE'
                                THEN 'inactive_to_inactive'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.norm_status = 'REMOVED'
                                THEN 'inactive_to_removed'
                            WHEN t0.norm_status = 'INACTIVE' AND t1.voter_key IS NULL
                                THEN 'inactive_to_dropped_from_file'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'ACTIVE'
                                THEN 'removed_to_active'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'INACTIVE'
                                THEN 'removed_to_inactive'
                            WHEN t0.norm_status = 'REMOVED' AND t1.norm_status = 'REMOVED'
                                THEN 'removed_to_removed'
                            WHEN t0.norm_status = 'REMOVED' AND t1.voter_key IS NULL
                                THEN 'removed_to_dropped_from_file'
                            WHEN t0.voter_key IS NULL AND t1.norm_status = 'ACTIVE'
                                THEN 'new_active'
                            WHEN t0.voter_key IS NULL AND t1.norm_status = 'INACTIVE'
                                THEN 'new_inactive'
                            WHEN t0.voter_key IS NULL AND t1.norm_status = 'REMOVED'
                                THEN 'new_removed'
                            WHEN t0.voter_key IS NULL
                                THEN 'new_other'
                            ELSE 'other_transition'
                        END AS status_transition,
                        COALESCE(t0.age_band_5yr, t1.age_band_5yr, 'UNKNOWN') AS age_band_5yr,
                        COALESCE(t0.party_bucket, t1.party_bucket, 'UNK') AS party_bucket,
                        COALESCE(
                            t0.self_reported_race, t1.self_reported_race
                        ) AS self_reported_race,
                        COALESCE(t0.is_protected, FALSE)
                            OR COALESCE(t1.is_protected, FALSE) AS is_protected
                    FROM norm_t0 t0
                    FULL OUTER JOIN norm_t1 t1 ON t0.voter_key = t1.voter_key
                )
                SELECT
                    county_fips_2022,
                    cohort_group,
                    status_transition,
                    age_band_5yr,
                    party_bucket,
                    self_reported_race
                FROM joined
                WHERE NOT is_protected
                """
            )

        # Immediately drop voter-level temp tables so voter_key/PII cannot survive past aggregation.
        con.execute("DROP TABLE norm_t0")
        con.execute("DROP TABLE norm_t1")

        # Extract exact counts for Table 1 and 2D tables.
        counties = [
            r[0]
            for r in con.execute(
                "SELECT DISTINCT county_fips_2022 FROM panel_transitions ORDER BY 1"
            ).fetchall()
        ]
        if not counties:
            raise ValueError("No eligible non-protected voter records found across snapshots.")

        t1_rows = con.execute(
            """
            SELECT county_fips_2022, cohort_group, status_transition, COUNT(*)::BIGINT
            FROM panel_transitions
            GROUP BY 1, 2, 3
            ORDER BY 1, 2, 3
            """
        ).fetchall()
        t1_counts: dict[tuple[str, str, str], int] = {}
        # Pre-seed canonical core transitions with explicit 0 so 0 stays cleanly distinct from NULL.
        for county in counties:
            for cohort, trans in CANONICAL_CORE_TRANSITIONS:
                t1_counts[(county, cohort, trans)] = 0
        for county, cohort, trans, cnt in t1_rows:
            t1_counts[(county, cohort, trans)] = int(cnt)

        county_t0_totals: dict[str, int] = {
            county: sum(
                cnt for (c, coh, _tr), cnt in t1_counts.items() if c == county and coh == "t0_panel"
            )
            for county in counties
        }

        def _fetch_2d(dim_col: str) -> dict[tuple[str, str, str, str], int]:
            rows = con.execute(
                f"""
                SELECT
                    county_fips_2022,
                    cohort_group,
                    {dim_col},
                    status_transition,
                    COUNT(*)::BIGINT
                FROM panel_transitions
                GROUP BY 1, 2, 3, 4
                ORDER BY 1, 2, 3, 4
                """
            ).fetchall()
            return {(c, coh, str(dv), tr): int(cnt) for c, coh, dv, tr, cnt in rows}

        age_counts = _fetch_2d("age_band_5yr")
        party_counts = _fetch_2d("party_bucket")

        race_eligible = (
            (allow_self_reported_race or col_map.self_reported_race_certified)
            and col_map.race is not None
            and (
                _resolve_optional_col(cols_t0, col_map.race) is not None
                or _resolve_optional_col(cols_t1, col_map.race) is not None
            )
        )
        race_known_count = (
            con.execute(
                "SELECT COUNT(*) FROM panel_transitions "
                "WHERE self_reported_race IS NOT NULL AND self_reported_race <> 'UNKNOWN'"
            ).fetchone()[0]
            if race_eligible
            else 0
        )
        emit_race = bool(race_eligible and race_known_count > 0)
        race_counts: dict[tuple[str, str, str, str], int] = {}
        if emit_race:
            race_rows = con.execute(
                """
                SELECT
                    county_fips_2022,
                    cohort_group,
                    COALESCE(self_reported_race, 'UNKNOWN'),
                    status_transition,
                    COUNT(*)::BIGINT
                FROM panel_transitions
                GROUP BY 1, 2, 3, 4
                ORDER BY 1, 2, 3, 4
                """
            ).fetchall()
            race_counts = {(c, coh, str(dv), tr): int(cnt) for c, coh, dv, tr, cnt in race_rows}
    finally:
        con.close()

    td_counts: dict[str, dict[tuple[str, str, str, str], int]] = {
        "age": age_counts,
        "party": party_counts,
    }
    if emit_race:
        td_counts["race"] = race_counts

    plan = compute_leak_proof_suppression(
        t1_counts,
        td_counts,
        county_t0_totals,
        min_k=min_cell_k,
        protected_t0_counts=protected_t0_counts,
    )

    out_root = Path(output_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    suppressed_counts: dict[str, int] = {}

    def _safe_total(county: str) -> int | None:
        if county in plan.suppressed_county_t0_totals:
            return None
        tot = county_t0_totals.get(county, 0)
        return tot if tot >= min_cell_k else None

    def _safe_rate(cohort: str, cnt: int | None, tot: int | None) -> float | None:
        if cohort != "t0_panel" or cnt is None or tot is None or tot <= 0:
            return None
        return float(cnt) / float(tot)

    # --- Build & Write Table 1: county_status_transitions.parquet ---
    t1_schema = pa.schema(
        [
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("county_fips_2022", pa.string(), nullable=False),
            pa.field("snapshot_t0_date", pa.string(), nullable=False),
            pa.field("snapshot_t1_date", pa.string(), nullable=False),
            pa.field("cohort_group", pa.string(), nullable=False),
            pa.field("status_transition", pa.string(), nullable=False),
            pa.field("voter_count", pa.int64(), nullable=True),
            pa.field("is_suppressed", pa.bool_(), nullable=False),
            pa.field("suppression_role", pa.string(), nullable=False),
            pa.field("county_t0_total", pa.int64(), nullable=True),
            pa.field("voter_churn_rate", pa.float64(), nullable=True),
            pa.field("data_license", pa.string(), nullable=False),
        ]
    )
    t1_cols: dict[str, list[Any]] = {f.name: [] for f in t1_schema}
    for (county, cohort, trans), exact_cnt in sorted(t1_counts.items()):
        if cohort == "t0_panel" and county in plan.blackout_t0_counties:
            continue
        role = plan.t1_roles.get((county, cohort, trans), "none")
        is_supp = role != "none"
        pub_role = "suppressed" if is_supp else "none"
        pub_cnt = None if is_supp else exact_cnt
        pub_tot = _safe_total(county)
        t1_cols["State_Abbr"].append(st)
        t1_cols["county_fips_2022"].append(county)
        t1_cols["snapshot_t0_date"].append(t0_date)
        t1_cols["snapshot_t1_date"].append(t1_date)
        t1_cols["cohort_group"].append(cohort)
        t1_cols["status_transition"].append(trans)
        t1_cols["voter_count"].append(pub_cnt)
        t1_cols["is_suppressed"].append(is_supp)
        t1_cols["suppression_role"].append(pub_role)
        t1_cols["county_t0_total"].append(pub_tot)
        t1_cols["voter_churn_rate"].append(_safe_rate(cohort, pub_cnt, pub_tot))
        t1_cols["data_license"].append(data_license)

    t1_table = pa.Table.from_arrays(
        [pa.array(t1_cols[f.name], type=f.type) for f in t1_schema],
        schema=t1_schema,
    )
    t1_supp_n = sum(1 for x in t1_cols["is_suppressed"] if x)
    t1_min_pub = min(
        (c for c in t1_cols["voter_count"] if c is not None and c > 0),
        default=None,
    )
    pq_p, rec_p, odcs_p = _write_parquet_with_odcs_and_receipt(
        t1_table,
        out_root / "county_status_transitions.parquet",
        dataset_id="voter_panel_county_status_transitions",
        table_name="county_status_transitions",
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "cohort_group",
            "status_transition",
        ),
        description=(
            "Zero-PII county x status_transition longitudinal voter-roll churn aggregates "
            "with k >= 11 primary and complementary suppression."
        ),
        data_license=data_license,
        min_cell_k=min_cell_k,
        raw_sha256=raw_hashes,
        extra_meta={
            "effective_linkage_backend": effective_backend,
            "grain": "county_fips_2022 x status_transition",
            "linkage_engine": linkage_engine,
            "min_unsuppressed_nonzero_cell": t1_min_pub,
            "suppressed_cell_count": t1_supp_n,
        },
    )
    parquets["county_status_transitions"] = pq_p
    receipts["county_status_transitions"] = rec_p
    odcs_contracts["county_status_transitions"] = odcs_p
    row_counts["county_status_transitions"] = t1_table.num_rows
    suppressed_counts["county_status_transitions"] = t1_supp_n

    # --- Build & Write 2D Tables: age, party, optional race ---
    dim_specs: list[tuple[str, str, str, str, str, bool]] = [
        (
            "age",
            "county_age_transitions",
            "voter_panel_county_age_transitions",
            "age_band_5yr",
            "Zero-PII county x age_band_5yr x status_transition voter-roll churn aggregates "
            "with k >= 11 primary and complementary suppression.",
            False,
        ),
        (
            "party",
            "county_party_transitions",
            "voter_panel_county_party_transitions",
            "party_bucket",
            "Zero-PII county x party_bucket x status_transition voter-roll churn aggregates "
            "with k >= 11 primary and complementary suppression.",
            False,
        ),
    ]
    if emit_race:
        dim_specs.append(
            (
                "race",
                "county_race_transitions",
                "voter_panel_county_race_transitions",
                "self_reported_race",
                "Zero-PII county x self_reported_race x status_transition voter-roll churn "
                "aggregates (self-reported race states only) with k >= 11 suppression.",
                True,
            )
        )

    for dim_key, tbl_name, ds_id, dim_col, desc, include_vintage in dim_specs:
        fields = [
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("county_fips_2022", pa.string(), nullable=False),
            pa.field("snapshot_t0_date", pa.string(), nullable=False),
            pa.field("snapshot_t1_date", pa.string(), nullable=False),
            pa.field("cohort_group", pa.string(), nullable=False),
            pa.field(dim_col, pa.string(), nullable=False),
        ]
        if include_vintage:
            fields.append(pa.field("race_taxonomy_vintage", pa.string(), nullable=False))
        fields.extend(
            [
                pa.field("status_transition", pa.string(), nullable=False),
                pa.field("voter_count", pa.int64(), nullable=True),
                pa.field("is_suppressed", pa.bool_(), nullable=False),
                pa.field("suppression_role", pa.string(), nullable=False),
                pa.field("county_t0_total", pa.int64(), nullable=True),
                pa.field("voter_churn_rate", pa.float64(), nullable=True),
                pa.field("data_license", pa.string(), nullable=False),
            ]
        )
        schema_d = pa.schema(fields)
        cols_d: dict[str, list[Any]] = {f.name: [] for f in schema_d}
        counts_d = td_counts[dim_key]
        roles_d = plan.td_roles[dim_key]
        for (county, cohort, dim_val, trans), exact_cnt in sorted(counts_d.items()):
            if cohort == "t0_panel" and county in plan.blackout_t0_counties:
                continue
            role = roles_d.get((county, cohort, dim_val, trans), "none")
            is_supp = role != "none"
            pub_role = "suppressed" if is_supp else "none"
            pub_cnt = None if is_supp else exact_cnt
            pub_tot = _safe_total(county)
            cols_d["State_Abbr"].append(st)
            cols_d["county_fips_2022"].append(county)
            cols_d["snapshot_t0_date"].append(t0_date)
            cols_d["snapshot_t1_date"].append(t1_date)
            cols_d["cohort_group"].append(cohort)
            cols_d[dim_col].append(dim_val)
            if include_vintage:
                cols_d["race_taxonomy_vintage"].append(col_map.race_taxonomy_vintage)
            cols_d["status_transition"].append(trans)
            cols_d["voter_count"].append(pub_cnt)
            cols_d["is_suppressed"].append(is_supp)
            cols_d["suppression_role"].append(pub_role)
            cols_d["county_t0_total"].append(pub_tot)
            cols_d["voter_churn_rate"].append(_safe_rate(cohort, pub_cnt, pub_tot))
            cols_d["data_license"].append(data_license)

        tbl_d = pa.Table.from_arrays(
            [pa.array(cols_d[f.name], type=f.type) for f in schema_d],
            schema=schema_d,
        )
        supp_n = sum(1 for x in cols_d["is_suppressed"] if x)
        min_pub = min(
            (c for c in cols_d["voter_count"] if c is not None and c > 0),
            default=None,
        )
        pq_p, rec_p, odcs_p = _write_parquet_with_odcs_and_receipt(
            tbl_d,
            out_root / f"{tbl_name}.parquet",
            dataset_id=ds_id,
            table_name=tbl_name,
            primary_key=(
                "State_Abbr",
                "county_fips_2022",
                "snapshot_t0_date",
                "snapshot_t1_date",
                "cohort_group",
                dim_col,
                "status_transition",
            ),
            description=desc,
            data_license=data_license,
            min_cell_k=min_cell_k,
            raw_sha256=raw_hashes,
            extra_meta={
                "grain": f"county_fips_2022 x {dim_col} x status_transition",
                "min_unsuppressed_nonzero_cell": min_pub,
                "suppressed_cell_count": supp_n,
            },
        )
        parquets[tbl_name] = pq_p
        receipts[tbl_name] = rec_p
        odcs_contracts[tbl_name] = odcs_p
        row_counts[tbl_name] = tbl_d.num_rows
        suppressed_counts[tbl_name] = supp_n

    return PartnerExportResult(
        output_dir=out_root,
        parquets=parquets,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
        suppressed_counts=suppressed_counts,
        race_table_emitted=emit_race,
        data_license=data_license,
        linkage_engine=linkage_engine,
        effective_linkage_backend=effective_backend,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Offline zero-PII partner DuckDB exporter producing k >= 11 suppressed 1D/2D "
            "county voter-roll churn Parquets, ODCS v3.2.0 contracts, and SHA-256 receipts."
        )
    )
    p.add_argument("--snapshot-t0", type=Path, required=True, help="Local CSV/Parquet at t0.")
    p.add_argument("--snapshot-t1", type=Path, required=True, help="Local CSV/Parquet at t1.")
    p.add_argument("--output-dir", type=Path, required=True, help="Output directory for Parquets.")
    p.add_argument("--state-abbr", type=str, required=True, help="2-letter state code (e.g. NC).")
    p.add_argument("--t0-date", type=str, required=True, help="ISO snapshot t0 date (YYYY-MM-DD).")
    p.add_argument("--t1-date", type=str, required=True, help="ISO snapshot t1 date (YYYY-MM-DD).")
    p.add_argument(
        "--preset",
        choices=available_presets(),
        default="generic",
        help="Built-in vendor or Voteshield/reggie state column mapping preset.",
    )
    p.add_argument(
        "--mapping-file",
        type=Path,
        default=None,
        help="Optional YAML or JSON file overriding column mappings.",
    )
    p.add_argument(
        "--reggie-config",
        type=Path,
        default=None,
        help="Optional local Voteshield/reggie configs/data/<state>.yaml metadata file.",
    )
    p.add_argument(
        "--linkage-engine",
        choices=sorted(ALLOWED_LINKAGE_ENGINES),
        default="exact",
        help=(
            "Record linkage mode: 'exact' (default deterministic voter_id), 'splink' (optional "
            "Splink v4 DuckDBAPI Fellegi-Sunter), or 'fellegi_sunter_duckdb' (zero-dep SQL)."
        ),
    )
    p.add_argument(
        "--splink-match-threshold",
        type=float,
        default=0.90,
        help="Minimum posterior match probability for probabilistic linkage (default 0.90).",
    )
    p.add_argument(
        "--splink-allow-duckdb-fallback",
        action="store_true",
        help="Allow pure-DuckDB Fellegi-Sunter SQL fallback if optional splink is not installed.",
    )
    p.add_argument(
        "--min-cell-k",
        type=int,
        default=DEFAULT_MIN_CELL_K,
        help="Minimum unsuppressed non-zero cell count (must be >= 11).",
    )
    p.add_argument(
        "--data-license",
        choices=sorted(ALLOWED_DATA_LICENSES),
        default="CC-BY-NC-4.0",
        help=(
            "Derived aggregate data license (CC-BY-NC-4.0 default for commercial-restricted rolls)."
        ),
    )
    p.add_argument(
        "--allow-self-reported-race",
        action="store_true",
        help="Emit county_race_transitions.parquet ONLY when genuine self-reported race exists.",
    )
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    res = export_partner_churn(
        snapshot_t0=args.snapshot_t0,
        snapshot_t1=args.snapshot_t1,
        output_dir=args.output_dir,
        state_abbr=args.state_abbr,
        t0_date=args.t0_date,
        t1_date=args.t1_date,
        preset=args.preset,
        mapping_file=args.mapping_file,
        reggie_config_file=args.reggie_config,
        min_cell_k=args.min_cell_k,
        data_license=args.data_license,
        allow_self_reported_race=args.allow_self_reported_race,
        linkage_engine=args.linkage_engine,
        splink_match_threshold=args.splink_match_threshold,
        splink_allow_duckdb_fallback=args.splink_allow_duckdb_fallback,
    )
    summary = {
        "output_dir": str(res.output_dir),
        "tables": sorted(res.parquets.keys()),
        "row_counts": res.row_counts,
        "suppressed_counts": res.suppressed_counts,
        "race_table_emitted": res.race_table_emitted,
        "data_license": res.data_license,
        "linkage_engine": res.linkage_engine,
        "effective_linkage_backend": res.effective_linkage_backend,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
