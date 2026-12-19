"""Standalone ODCS v3.2.0 DataContract generator and Arrow schema parity verifier.

Implements DDK's exact Arrow declaration profile (``urn:ddk:odcs:arrow-declaration:3``) using
pure Python stdlib and ``pyarrow`` with zero ``ddk`` runtime dependency so ``eavs_clc`` stays
100% standalone while remaining mechanically interoperable with DDK catalogs, RefSpec concept
registries, and SpicyGov / Congressional-Tech federation.

Contract boundary (3-bucket model):
1. Raw upstream files (``data/raw/**`` & transient Tier C streams): NO ODCS contracts
   (pinned strictly by SHA-256 + capture metadata in ``build_manifest.json`` / ``.sha256.json``).
2. External normalized Parquet tables (``data/external/**``, ``companions*/``): emit ODCS v3.2.0
   contracts tagged ``origin="publisher"`` or ``"third_party"``.
3. Internal EAVS tables (``data/cleaned/**``, ``data/enriched/**``, ``data/processed/**``, and
   analytical marts): emit ODCS v3.2.0 contracts tagged ``origin="rule"`` with explicit
   ``primaryKey``, declared verified ``relationships``, and ``visibility="internal"`` for
   diagnostic/helper tables.

Bitemporal geographic succession guardrail:
Never assert ``owl:sameAs`` across historical geographic splits or renames (e.g., CT legacy
counties ``09001-09015`` vs. 2022 Planning Regions ``09110-09190``, VA Bedford City ``51515``
vs. ``51019``, or ``historical_geo_overrides.csv``). Model succession strictly via explicit
bridge-table relationships referencing ``eavs_geo_bridge.parquet`` (``match="project_rule"``).
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
import importlib
import json
from pathlib import Path
import re
from typing import Any, Literal

from loguru import logger
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import ConnectorTier, EntityGrain, receipt_path_for
from eavs.config import resolve_data_dir
from eavs.io import file_sha256, write_text_atomic
from eavs.provenance import (
    VALID_MANIFEST_TIERS,
    _classify_rel_tier,
    _normalize_manifest_tiers,
)

ODCS_API_VERSION: str = "v3.2.0"
ODCS_CONTRACT_VERSION: str = "1.0.0"
DDK_ARROW_EXACT_PROFILE: str = "urn:ddk:odcs:arrow-declaration:3"
DDK_ARROW_OBSERVER_PROFILE: str = "urn:ddk:metadata:arrow-odcs:3"

ContractOrigin = Literal["publisher", "third_party", "rule"]
ContractVisibility = Literal["public", "internal"]
ConceptKind = Literal["identifier", "attribute"]


@dataclass(frozen=True)
class ConceptDef:
    """Shared DDK/RefSpec semantic concept definition."""

    key: str
    urn: str
    kind: ConceptKind
    description: str
    exact_match: tuple[str, ...] = ()


# Canonical RefSpec URNs (reused verbatim where columns match cross-catalog spines) plus
# civic-election concepts for EAVS & companion tables.
CONCEPT_REGISTRY: dict[str, ConceptDef] = {
    # --- Core EAVS / Civic Geography Identifiers ---
    "eavs-row-id": ConceptDef(
        key="eavs-row-id",
        urn="urn:ddk:eavs:concept:eavs-row-id",
        kind="identifier",
        description="Deterministic row key (Year, State_Abbr, FIPSCode) in EAVS timeseries.",
    ),
    "eavs-fips-10": ConceptDef(
        key="eavs-fips-10",
        urn="urn:ddk:eavs:concept:eavs-fips-10",
        kind="identifier",
        description="10-digit zero-padded EAC EAVS reporting jurisdiction FIPSCode.",
    ),
    "county-fips-2020": ConceptDef(
        key="county-fips-2020",
        urn="urn:ddk:eavs:concept:county-fips-2020",
        kind="identifier",
        description=(
            "5-digit Census 2020 vintage county FIPS (retains CT legacy counties 09001-09015)."
        ),
    ),
    "county-fips-2022": ConceptDef(
        key="county-fips-2022",
        urn="urn:ddk:eavs:concept:county-fips-2022",
        kind="identifier",
        description=(
            "5-digit Census 2022+ county/equivalent FIPS (uses CT Planning Regions 09110-09190)."
        ),
    ),
    "ct-town-fips": ConceptDef(
        key="ct-town-fips",
        urn="urn:ddk:eavs:concept:ct-town-fips",
        kind="identifier",
        description=(
            "10-digit Connecticut town/MCD FIPS bridging legacy counties and Planning Regions."
        ),
    ),
    "cd-118": ConceptDef(
        key="cd-118",
        urn="urn:ddk:eavs:concept:cd-118",
        kind="identifier",
        description="4-digit 118th U.S. Congressional District GEOID (state FIPS + district).",
    ),
    "cd-119": ConceptDef(
        key="cd-119",
        urn="urn:ddk:eavs:concept:cd-119",
        kind="identifier",
        description="4-digit 119th U.S. Congressional District GEOID (state FIPS + district).",
    ),
    "zcta3": ConceptDef(
        key="zcta3",
        urn="urn:ddk:eavs:concept:zcta3",
        kind="identifier",
        description="3-digit USPS ZIP prefix / ZCTA3 geographic unit.",
    ),
    "election-year": ConceptDef(
        key="election-year",
        urn="urn:ddk:eavs:concept:election-year",
        kind="identifier",
        description="Four-digit federal or state election cycle year.",
    ),
    "state-abbr": ConceptDef(
        key="state-abbr",
        urn="urn:ddk:eavs:concept:state-abbr",
        kind="identifier",
        description=(
            "Two-letter uppercase USPS state, DC, or territory abbreviation (56 EAVS units)."
        ),
    ),
    # --- Shared RefSpec Cross-Catalog Spine Identifiers ---
    "bioguide-id": ConceptDef(
        key="bioguide-id",
        urn="urn:ddk:legislative:concept:bioguide-id",
        kind="identifier",
        description="Biographical Directory of the United States Congress member identifier.",
        exact_match=("https://www.wikidata.org/entity/P1157",),
    ),
    "bill-id": ConceptDef(
        key="bill-id",
        urn="urn:ddk:legislative:concept:bill-id",
        kind="identifier",
        description="Canonical federal bill identifier ({congress}-{bill_type}-{bill_number}).",
    ),
    "icpsr-id": ConceptDef(
        key="icpsr-id",
        urn="urn:ddk:legislative:concept:icpsr-id",
        kind="identifier",
        description="ICPSR legislator identifier (Voteview / DW-NOMINATE).",
    ),
    "roll-call-id": ConceptDef(
        key="roll-call-id",
        urn="urn:ddk:legislative:concept:roll-call-id",
        kind="identifier",
        description="Legislative roll-call vote identifier.",
    ),
    "fec-candidate-id": ConceptDef(
        key="fec-candidate-id",
        urn="urn:ddk:fec:concept:candidate-id",
        kind="identifier",
        description="Federal Election Commission (FEC) candidate identifier.",
    ),
    "federal-register-document-number": ConceptDef(
        key="federal-register-document-number",
        urn="urn:ddk:regulatory:concept:federal-register-document-number",
        kind="identifier",
        description="Federal Register published document number.",
    ),
    "cfr-reference": ConceptDef(
        key="cfr-reference",
        urn="urn:ddk:regulatory:concept:cfr-reference",
        kind="identifier",
        description="Code of Federal Regulations title/part reference.",
    ),
    "courtlistener-court-id": ConceptDef(
        key="courtlistener-court-id",
        urn="urn:ddk:judicial:concept:courtlistener-court-id",
        kind="identifier",
        description="CourtListener canonical court slug identifier.",
    ),
    "courtlistener-cluster-id": ConceptDef(
        key="courtlistener-cluster-id",
        urn="urn:ddk:judicial:concept:courtlistener-cluster-id",
        kind="identifier",
        description="CourtListener opinion cluster identifier.",
    ),
    "opensecrets-id": ConceptDef(
        key="opensecrets-id",
        urn="urn:ddk:campaign-finance:concept:opensecrets-id",
        kind="identifier",
        description="OpenSecrets CRP candidate/politician identifier.",
        exact_match=("https://www.wikidata.org/entity/P2686",),
    ),
    "votesmart-id": ConceptDef(
        key="votesmart-id",
        urn="urn:ddk:campaign-finance:concept:votesmart-id",
        kind="identifier",
        description="Vote Smart candidate/official identifier.",
    ),
    "ballotpedia-title": ConceptDef(
        key="ballotpedia-title",
        urn="urn:ddk:campaign-finance:concept:ballotpedia-title",
        kind="identifier",
        description="Ballotpedia page title/slug identifier.",
        exact_match=("https://www.wikidata.org/entity/P2390",),
    ),
    # --- Core Harmonized Civic-Election Attributes ---
    "nvra-removal-nonvoting-a12e": ConceptDef(
        key="nvra-removal-nonvoting-a12e",
        urn="urn:ddk:eavs:concept:nvra-removal-nonvoting-a12e",
        kind="attribute",
        description=(
            "NVRA Section 8(d) removals for failure to vote + non-response (EAVS A12e, NOT A12d)."
        ),
    ),
    "mail-rejection-count": ConceptDef(
        key="mail-rejection-count",
        urn="urn:ddk:eavs:concept:mail-rejection-count",
        kind="attribute",
        description="Count of rejected mail/absentee ballots.",
    ),
    "cvap-adult-citizen": ConceptDef(
        key="cvap-adult-citizen",
        urn="urn:ddk:eavs:concept:cvap-adult-citizen",
        kind="attribute",
        description="Citizen Voting Age Population (adult U.S. citizens age 18+).",
    ),
    "paperless-dre-flag": ConceptDef(
        key="paperless-dre-flag",
        urn="urn:ddk:eavs:concept:paperless-dre-flag",
        kind="attribute",
        description=(
            "Indicator for jurisdictions deploying paperless DRE voting equipment without VVPAT."
        ),
    ),
    "residual-vote-rate": ConceptDef(
        key="residual-vote-rate",
        urn="urn:ddk:eavs:concept:residual-vote-rate",
        kind="attribute",
        description="Share of ballots cast with undervotes or overvotes in the benchmark contest.",
    ),
    "polling-place-site": ConceptDef(
        key="polling-place-site",
        urn="urn:ddk:eavs:concept:polling-place-site",
        kind="attribute",
        description="Public in-person voting, early voting, vote center, or ballot drop-box site.",
    ),
}

# Column-name heuristics for automatic identifier/attribute concept tagging (never creates
# unverified relationships; only tags shared DDK concepts for candidate discovery).
_DEFAULT_COLUMN_CONCEPTS: dict[str, str] = {
    "state_abbr": "state-abbr",
    "year": "election-year",
    "election_year": "election-year",
    "fipscode": "eavs-fips-10",
    "county_fips_2020": "county-fips-2020",
    "county_fips_2022": "county-fips-2022",
    "ct_town_fips": "ct-town-fips",
    "cd118": "cd-118",
    "cd119": "cd-119",
    "cd_geoid_118": "cd-118",
    "cd_geoid_119": "cd-119",
    "zcta3": "zcta3",
    "zip3": "zcta3",
    "bioguide_id": "bioguide-id",
    "congress_bill_id": "bill-id",
    "icpsr": "icpsr-id",
    "icpsr_id": "icpsr-id",
    "roll_call_id": "roll-call-id",
    "fec_id": "fec-candidate-id",
    "fec_candidate_id": "fec-candidate-id",
    "document_number": "federal-register-document-number",
    "court_id": "courtlistener-court-id",
    "cluster_id": "courtlistener-cluster-id",
    "opensecrets_id": "opensecrets-id",
    "votesmart_id": "votesmart-id",
    "ballotpedia": "ballotpedia-title",
    "remov_novote": "nvra-removal-nonvoting-a12e",
    "residual_vote_rate": "residual-vote-rate",
    "cvap_est": "cvap-adult-citizen",
    "cvap_total": "cvap-adult-citizen",
}

_DECIMAL128_RE = re.compile(r"^decimal128\(([1-9]\d*),(\d+)\)$")
_DECIMAL256_RE = re.compile(r"^decimal256\(([1-9]\d*),(\d+)\)$")
_FIXED_BIN_RE = re.compile(r"^fixed\[([1-9]\d*)\]$")

_INT_ARROW_TO_ODCS: dict[pa.DataType, tuple[str, str]] = {
    pa.int8(): ("i8", "Int8"),
    pa.int16(): ("i16", "Int16"),
    pa.int32(): ("i32", "Int32"),
    pa.int64(): ("i64", "Int64"),
    pa.uint8(): ("u8", "UInt8"),
    pa.uint16(): ("u16", "UInt16"),
    pa.uint32(): ("u32", "UInt32"),
    pa.uint64(): ("u64", "UInt64"),
}
_INT_FORMAT_TO_ARROW: dict[str, tuple[pa.DataType, str]] = {
    fmt: (atype, phys) for atype, (fmt, phys) in _INT_ARROW_TO_ODCS.items()
}

_FLOAT_ARROW_TO_ODCS: dict[pa.DataType, tuple[str, str]] = {
    pa.float32(): ("f32", "Float32"),
    pa.float64(): ("f64", "Float64"),
}
_FLOAT_FORMAT_TO_ARROW: dict[str, tuple[pa.DataType, str]] = {
    fmt: (atype, phys) for atype, (fmt, phys) in _FLOAT_ARROW_TO_ODCS.items()
}


@dataclass(frozen=True)
class RelationshipSpec:
    """Declared verified foreign-key or bitemporal bridge relationship in ODCS v3.2.0."""

    from_columns: tuple[str, ...]
    to_dataset: str
    to_columns: tuple[str, ...]
    relationship_type: Literal["foreignKey", "project_rule"] = "foreignKey"
    description: str = ""

    def to_odcs_dict(self) -> dict[str, Any]:
        if len(self.from_columns) != len(self.to_columns) or not self.from_columns:
            raise ValueError(
                f"Invalid relationship column mapping: {self.from_columns!r} -> {self.to_columns!r}"
            )
        from_val: str | list[str] = (
            self.from_columns[0] if len(self.from_columns) == 1 else list(self.from_columns)
        )
        to_val: str | list[str] = (
            f"{self.to_dataset}.{self.to_columns[0]}"
            if len(self.to_columns) == 1
            else [f"{self.to_dataset}.{c}" for c in self.to_columns]
        )
        out: dict[str, Any] = {
            "type": self.relationship_type,
            "from": from_val,
            "to": to_val,
        }
        if self.description:
            out["description"] = self.description
        return out


@dataclass(frozen=True)
class DatasetSpec:
    """Declarative ODCS v3.2.0 metadata contract for one normalized or internal Parquet table."""

    dataset_id: str
    table_name: str
    tier: ConnectorTier
    origin: ContractOrigin
    entity_grain: EntityGrain
    pii_status: str = "no_pii_aggregate"
    primary_key: tuple[str, ...] = ()
    relationships: tuple[RelationshipSpec, ...] = ()
    concept_tags: Mapping[str, str] = field(default_factory=dict)
    caveats: tuple[str, ...] = ()
    visibility: ContractVisibility = "public"
    description: str = ""
    physical_name: str | None = None
    domain: str = "eavs_clc"
    tags: tuple[str, ...] = ()


def infer_default_concept_tags(column_names: Sequence[str]) -> dict[str, str]:
    """Infer canonical concept registry keys for recognized shared join/measure columns."""
    out: dict[str, str] = {}
    for col in column_names:
        low = str(col).strip().lower()
        if low in _DEFAULT_COLUMN_CONCEPTS:
            out[str(col)] = _DEFAULT_COLUMN_CONCEPTS[low]
    return out


def arrow_type_to_odcs(pa_type: pa.DataType, *, field_name: str = "") -> dict[str, Any]:
    """Map a PyArrow DataType to exact ODCS v3.2.0 fields under arrow-declaration:3."""
    if pa.types.is_string(pa_type):
        return {"logicalType": "string", "physicalType": "Utf8"}
    if pa.types.is_large_string(pa_type):
        return {"logicalType": "string", "physicalType": "LargeUtf8"}
    if pa_type in _INT_ARROW_TO_ODCS:
        fmt, phys = _INT_ARROW_TO_ODCS[pa_type]
        return {
            "logicalType": "integer",
            "logicalTypeOptions": {"format": fmt},
            "physicalType": phys,
        }
    if pa_type in _FLOAT_ARROW_TO_ODCS:
        fmt, phys = _FLOAT_ARROW_TO_ODCS[pa_type]
        return {
            "logicalType": "number",
            "logicalTypeOptions": {"format": fmt},
            "physicalType": phys,
        }
    if pa.types.is_boolean(pa_type):
        return {"logicalType": "boolean", "physicalType": "Boolean"}
    if pa.types.is_date32(pa_type):
        return {"logicalType": "date", "physicalType": "Date32"}
    if pa.types.is_decimal128(pa_type):
        return {
            "logicalType": "number",
            "physicalType": f"decimal128({pa_type.precision},{pa_type.scale})",
        }
    if pa.types.is_decimal256(pa_type):
        return {
            "logicalType": "number",
            "physicalType": f"decimal256({pa_type.precision},{pa_type.scale})",
        }
    if pa.types.is_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": "binary",
        }
    if pa.types.is_large_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": "large_binary",
        }
    if pa.types.is_fixed_size_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": f"fixed[{pa_type.byte_width}]",
        }
    if pa.types.is_timestamp(pa_type):
        frac_map = {"s": "", "ms": ".SSS", "us": ".SSSSSS", "ns": ".SSSSSSSSS"}
        frac = frac_map.get(pa_type.unit, ".SSSSSS")
        if pa_type.tz is not None:
            if pa_type.tz not in {"UTC", "Etc/UTC", "+00:00"}:
                raise ValueError(
                    f"Unsupported non-UTC timestamp timezone {pa_type.tz!r} on {field_name!r}."
                )
            return {
                "logicalType": "timestamp",
                "logicalTypeOptions": {
                    "timezone": True,
                    "defaultTimezone": "UTC",
                    "format": f"yyyy-MM-dd'T'HH:mm:ss{frac}XXX",
                },
                "physicalType": f"Timestamp({pa_type.unit}, UTC)",
            }
        return {
            "logicalType": "timestamp",
            "logicalTypeOptions": {
                "timezone": False,
                "format": f"yyyy-MM-dd'T'HH:mm:ss{frac}",
            },
            "physicalType": f"Timestamp({pa_type.unit})",
        }
    if pa.types.is_time64(pa_type):
        frac = ".SSSSSSSSS" if pa_type.unit == "ns" else ".SSSSSS"
        return {
            "logicalType": "time",
            "logicalTypeOptions": {"timezone": False, "format": f"HH:mm:ss{frac}"},
            "physicalType": f"Time64({pa_type.unit})",
        }
    if pa.types.is_list(pa_type) or pa.types.is_large_list(pa_type):
        val_field = pa_type.value_field
        item_decl = arrow_type_to_odcs(val_field.type, field_name=f"{field_name}.element")
        item_decl["name"] = "element"
        item_decl["required"] = not val_field.nullable
        return {
            "logicalType": "array",
            "physicalType": "LargeList" if pa.types.is_large_list(pa_type) else "List",
            "items": item_decl,
        }
    if pa.types.is_struct(pa_type):
        if len(pa_type) == 0:
            raise ValueError(
                f"Empty Arrow struct is unsupported in arrow-declaration:3: {field_name}"
            )
        children: list[dict[str, Any]] = []
        for idx in range(len(pa_type)):
            child = pa_type.field(idx)
            child_decl = arrow_type_to_odcs(child.type, field_name=f"{field_name}.{child.name}")
            child_decl["name"] = child.name
            child_decl["required"] = not child.nullable
            children.append(child_decl)
        return {
            "logicalType": "object",
            "physicalType": "Struct",
            "properties": children,
        }
    if pa.types.is_null(pa_type):
        return {"logicalType": "string", "physicalType": "Null"}
    raise ValueError(f"Unsupported Arrow type {pa_type!r} on field {field_name!r} for ODCS v3.2.0.")


def odcs_property_to_arrow(prop: Mapping[str, Any]) -> pa.DataType:
    """Reconstruct exact PyArrow DataType from an ODCS arrow-declaration:3 property dict."""
    ltype = str(prop.get("logicalType") or "")
    opts = prop.get("logicalTypeOptions") or {}
    phys = str(prop.get("physicalType") or "")
    fmt = opts.get("format") if isinstance(opts, Mapping) else None

    if ltype == "string":
        if fmt == "binary":
            if phys == "binary":
                return pa.binary()
            if phys == "large_binary":
                return pa.large_binary()
            m_fix = _FIXED_BIN_RE.match(phys)
            if m_fix:
                return pa.binary(int(m_fix.group(1)))
            raise ValueError(f"Invalid binary physicalType: {phys!r}")
        if phys == "Null":
            return pa.null()
        if phys == "LargeUtf8":
            return pa.large_string()
        return pa.string()
    if ltype == "integer":
        if not isinstance(fmt, str) or fmt not in _INT_FORMAT_TO_ARROW:
            raise ValueError(f"Integer property missing explicit format (i8..u64): {prop!r}")
        return _INT_FORMAT_TO_ARROW[fmt][0]
    if ltype == "number":
        if fmt is not None:
            if not isinstance(fmt, str) or fmt not in _FLOAT_FORMAT_TO_ARROW:
                raise ValueError(f"Invalid number format: {fmt!r}")
            return _FLOAT_FORMAT_TO_ARROW[fmt][0]
        m128 = _DECIMAL128_RE.match(phys)
        if m128:
            return pa.decimal128(int(m128.group(1)), int(m128.group(2)))
        m256 = _DECIMAL256_RE.match(phys)
        if m256:
            return pa.decimal256(int(m256.group(1)), int(m256.group(2)))
        raise ValueError(
            f"Number property missing float format or canonical decimal physicalType: {prop!r}"
        )
    if ltype == "boolean":
        return pa.bool_()
    if ltype == "date":
        return pa.date32()
    if ltype == "timestamp":
        if isinstance(fmt, str) and ".SSSSSSSSS" in fmt:
            unit = "ns"
        elif isinstance(fmt, str) and ".SSSSSS" in fmt:
            unit = "us"
        elif isinstance(fmt, str) and ".SSS" in fmt:
            unit = "ms"
        elif phys.startswith("Timestamp(s"):
            unit = "s"
        else:
            unit = "us"
        tz_flag = bool(opts.get("timezone")) if isinstance(opts, Mapping) else False
        return pa.timestamp(unit, tz="UTC" if tz_flag else None)
    if ltype == "time":
        unit = "ns" if isinstance(fmt, str) and ".SSSSSSSSS" in fmt else "us"
        return pa.time64(unit)
    if ltype == "array":
        items = prop.get("items")
        if not isinstance(items, Mapping):
            raise ValueError(f"Array property missing items definition: {prop!r}")
        item_type = odcs_property_to_arrow(items)
        item_nullable = not bool(items.get("required", False))
        item_field = pa.field("element", item_type, nullable=item_nullable)
        return pa.large_list(item_field) if phys == "LargeList" else pa.list_(item_field)
    if ltype == "object":
        subprops = prop.get("properties")
        if not isinstance(subprops, Sequence) or not subprops:
            raise ValueError(f"Object property requires non-empty properties list: {prop!r}")
        fields = [
            pa.field(
                str(sp["name"]),
                odcs_property_to_arrow(sp),
                nullable=not bool(sp.get("required", False)),
            )
            for sp in subprops
        ]
        return pa.struct(fields)
    raise ValueError(f"Unsupported ODCS logicalType {ltype!r}: {prop!r}")


def _resolve_concept(concept_ref: str) -> ConceptDef:
    if concept_ref in CONCEPT_REGISTRY:
        return CONCEPT_REGISTRY[concept_ref]
    for cdef in CONCEPT_REGISTRY.values():
        if cdef.urn == concept_ref:
            return cdef
    raise ValueError(
        f"Unknown DDK concept {concept_ref!r}; register it in CONCEPT_REGISTRY before emitting."
    )


def build_odcs_contract(schema: pa.Schema, spec: DatasetSpec) -> dict[str, Any]:
    """Mechanically build a deterministic ODCS v3.2.0 DataContract from a PyArrow Schema."""
    col_names = [f.name for f in schema]
    if not col_names:
        raise ValueError(f"Cannot build ODCS contract for zero-column schema ({spec.dataset_id}).")
    missing_pk = [k for k in spec.primary_key if k not in col_names]
    if missing_pk:
        raise ValueError(f"DatasetSpec {spec.dataset_id} primary_key missing columns: {missing_pk}")

    merged_concepts = infer_default_concept_tags(col_names)
    merged_concepts.update(spec.concept_tags)

    pk_pos = {k: i + 1 for i, k in enumerate(spec.primary_key)}
    properties: list[dict[str, Any]] = []
    for fld in schema:
        prop: dict[str, Any] = {"name": fld.name}
        prop.update(arrow_type_to_odcs(fld.type, field_name=fld.name))
        prop["required"] = not fld.nullable
        if fld.name in pk_pos:
            prop["primaryKey"] = True
            prop["primaryKeyPosition"] = pk_pos[fld.name]
        if fld.name in merged_concepts:
            cdef = _resolve_concept(merged_concepts[fld.name])
            cprops: list[dict[str, Any]] = [
                {"vendor": "ddk", "property": "concept", "value": cdef.urn},
                {"vendor": "ddk", "property": "conceptKind", "value": cdef.kind},
                {"vendor": "ddk", "property": "conceptDescription", "value": cdef.description},
            ]
            if cdef.exact_match:
                cprops.append(
                    {
                        "vendor": "ddk",
                        "property": "exactMatch",
                        "value": list(cdef.exact_match),
                    }
                )
            prop["customProperties"] = cprops
        properties.append(prop)

    schema_obj: dict[str, Any] = {
        "id": spec.table_name,
        "name": spec.table_name,
        "physicalName": spec.physical_name or f"{spec.table_name}.parquet",
        "logicalType": "object",
        "physicalType": "parquet",
        "description": spec.description or f"Normalized {spec.table_name} Parquet table.",
        "properties": properties,
    }
    if spec.relationships:
        schema_obj["relationships"] = [rel.to_odcs_dict() for rel in spec.relationships]

    contract_custom_props: list[dict[str, Any]] = [
        {"vendor": "ddk", "property": "mappingProfile", "value": DDK_ARROW_EXACT_PROFILE},
        {"vendor": "ddk", "property": "observerProfile", "value": DDK_ARROW_OBSERVER_PROFILE},
        {"vendor": "eavs", "property": "origin", "value": spec.origin},
        {"vendor": "eavs", "property": "tier", "value": spec.tier},
        {"vendor": "eavs", "property": "entity_grain", "value": spec.entity_grain},
        {"vendor": "eavs", "property": "pii_status", "value": spec.pii_status},
        {"vendor": "eavs", "property": "visibility", "value": spec.visibility},
    ]
    if spec.caveats:
        contract_custom_props.append(
            {"vendor": "eavs", "property": "caveats", "value": list(spec.caveats)}
        )

    tags = sorted(
        {
            f"origin:{spec.origin}",
            f"tier:{spec.tier}",
            f"grain:{spec.entity_grain}",
            f"visibility:{spec.visibility}",
            *spec.tags,
        }
    )

    return {
        "apiVersion": ODCS_API_VERSION,
        "kind": "DataContract",
        "id": f"urn:eavs-clc:odcs:{spec.dataset_id}",
        "version": ODCS_CONTRACT_VERSION,
        "name": f"eavs_clc {spec.table_name}",
        "status": "active",
        "domain": spec.domain,
        "dataProduct": spec.domain,
        "description": {
            "purpose": spec.description
            or f"Deterministic ODCS {ODCS_API_VERSION} DataContract for {spec.dataset_id}.",
            "usage": "Verify Parquet Arrow schema parity under urn:ddk:odcs:arrow-declaration:3.",
        },
        "tags": tags,
        "customProperties": contract_custom_props,
        "schema": [schema_obj],
    }


def build_odcs_contract_from_parquet(parquet_path: Path, spec: DatasetSpec) -> dict[str, Any]:
    """Read Parquet Arrow footer metadata (zero row reads) and emit an ODCS v3.2.0 contract."""
    schema = pq.read_schema(Path(parquet_path))
    return build_odcs_contract(schema, spec)


def verify_odcs_arrow_parity(
    parquet_or_schema: Path | pa.Schema,
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> list[str]:
    """Return list of exact Arrow parity drift diagnostics (empty list == 100% parity)."""
    errors: list[str] = []
    if contract.get("apiVersion") != ODCS_API_VERSION:
        errors.append(
            f"Expected apiVersion={ODCS_API_VERSION!r}, got {contract.get('apiVersion')!r}."
        )
    if contract.get("kind") != "DataContract":
        errors.append(f"Expected kind='DataContract', got {contract.get('kind')!r}.")

    schema_list = contract.get("schema")
    if not isinstance(schema_list, Sequence) or not schema_list:
        return [*errors, "Contract missing non-empty 'schema' array."]

    target_obj: Mapping[str, Any] | None = None
    if table_name is None:
        if len(schema_list) != 1:
            return [
                *errors,
                f"Contract has {len(schema_list)} schema objects; pass table_name to select one.",
            ]
        target_obj = schema_list[0]
    else:
        for obj in schema_list:
            if isinstance(obj, Mapping) and obj.get("name") == table_name:
                target_obj = obj
                break
        if target_obj is None:
            return [*errors, f"Table {table_name!r} not found in ODCS contract schema."]

    actual = (
        parquet_or_schema
        if isinstance(parquet_or_schema, pa.Schema)
        else pq.read_schema(Path(parquet_or_schema))
    )
    props = target_obj.get("properties")
    if not isinstance(props, Sequence) or not props:
        return [*errors, "ODCS schema object missing non-empty 'properties'."]

    actual_names = [f.name for f in actual]
    declared_names = [str(p.get("name")) for p in props]
    if actual_names != declared_names:
        errors.append(
            f"Column name/order mismatch: actual={actual_names[:10]} vs "
            f"declared={declared_names[:10]} (len {len(actual_names)} vs {len(declared_names)})."
        )
        return errors

    for fld, prop in zip(actual, props, strict=True):
        try:
            expected_type = odcs_property_to_arrow(prop)
        except ValueError as exc:
            errors.append(f"Column {fld.name!r}: invalid ODCS declaration ({exc}).")
            continue
        if fld.type != expected_type:
            errors.append(
                f"Column {fld.name!r}: Arrow type mismatch actual={fld.type!r} "
                f"vs declared={expected_type!r}."
            )
        expected_nullable = not bool(prop.get("required", False))
        if fld.nullable != expected_nullable:
            errors.append(
                f"Column {fld.name!r}: nullability mismatch actual={fld.nullable} "
                f"vs declared={expected_nullable}."
            )
    return errors


def assert_odcs_arrow_parity(
    parquet_or_schema: Path | pa.Schema,
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> None:
    """Fail closed if Parquet/Arrow schema diverges from its ODCS v3.2.0 DataContract."""
    errors = verify_odcs_arrow_parity(parquet_or_schema, contract, table_name=table_name)
    if errors:
        raise ValueError("ODCS Arrow schema parity failure:\n- " + "\n- ".join(errors))


def write_odcs_contract(contract: Mapping[str, Any], out_path: Path) -> Path:
    """Atomically write an ODCS v3.2.0 DataContract JSON file with `0o644` permissions."""
    payload = json.dumps(contract, indent=2, ensure_ascii=False) + "\n"
    return write_text_atomic(payload, Path(out_path), encoding="utf-8")


# ---------------------------------------------------------------------------
# Full-Catalog ODCS v3.2.0 Emitter & Parity Verifier (3-Bucket Model)
# ---------------------------------------------------------------------------

_CATALOG_PARQUET_BUCKETS: tuple[str, ...] = ("cleaned", "external", "enriched", "processed")
_INTERNAL_VISIBILITY_TOKENS: tuple[str, ...] = (
    "sentinel",
    "anomal",
    "missingness",
    "diagnostic",
    "raw_check",
)
_VALID_ENTITY_GRAINS: frozenset[str] = frozenset(
    {"voter_aggregate", "public_facility", "election_office", "public_official"}
)

CORE_DATASET_SPECS: dict[str, DatasetSpec] = {
    "timeseries": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries",
        table_name="timeseries",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        description="Cleaned Core EAVS v2.0 jurisdiction-by-cycle timeseries Parquet.",
        physical_name="timeseries.parquet",
        tags=("core", "eavs", "timeseries"),
    ),
    "eavs_geo_bridge": DatasetSpec(
        dataset_id="eavs_cleaned_geo_bridge",
        table_name="eavs_geo_bridge",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        description=(
            "Bitemporal EAVS 2004-2024 geographic bridge mapping reporting units to both "
            "county_fips_2020 and county_fips_2022 without false owl:sameAs assertions."
        ),
        physical_name="eavs_geo_bridge.parquet",
        tags=("core", "eavs", "geo-bridge", "bitemporal"),
    ),
    "policy_survey": DatasetSpec(
        dataset_id="eavs_cleaned_policy_survey",
        table_name="policy_survey",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        description="Cleaned EAC Election Administration Policy Survey with ERIC membership.",
        physical_name="policy_survey.parquet",
        tags=("core", "eavs", "policy-survey", "eric"),
    ),
    "state_rates": DatasetSpec(
        dataset_id="eavs_processed_state_rates",
        table_name="state_rates",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        description="Coverage-guarded state-by-cycle EAVS rates with year-matched ACS CVAP.",
        physical_name="state_rates.parquet",
        tags=("core", "eavs", "state-rates"),
    ),
    "state_cvap_1yr": DatasetSpec(
        dataset_id="eavs_external_state_cvap_1yr",
        table_name="state_cvap_1yr",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        description="Census ACS 1-year state Citizen Voting Age Population (B29001).",
        physical_name="state_cvap_1yr.parquet",
        tags=("core", "census", "cvap"),
    ),
    "timeseries_sentinels": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_sentinels",
        table_name="timeseries_sentinels",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        visibility="internal",
        description="Internal lossless int8 sentinel matrix (-99/-88/-77/-66) for EAVS timeseries.",
        physical_name="timeseries_sentinels.parquet",
        tags=("core", "eavs", "sentinels", "internal"),
    ),
    "timeseries_missingness": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_missingness",
        table_name="timeseries_missingness",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="internal",
        description="Internal per-variable missingness & sentinel tally ledger.",
        physical_name="timeseries_missingness.parquet",
        tags=("core", "eavs", "missingness", "internal"),
    ),
    "timeseries_negative_anomalies": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_negative_anomalies",
        table_name="timeseries_negative_anomalies",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="internal",
        description=(
            "Internal log of non-sentinel negative numeric anomalies stripped from raw EAVS."
        ),
        physical_name="timeseries_negative_anomalies.parquet",
        tags=("core", "eavs", "anomalies", "internal"),
    ),
    "policy_survey_sentinels": DatasetSpec(
        dataset_id="eavs_cleaned_policy_survey_sentinels",
        table_name="policy_survey_sentinels",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="internal",
        description="Internal int8 sentinel ledger for EAC Policy Survey.",
        physical_name="policy_survey_sentinels.parquet",
        tags=("core", "eavs", "policy-survey", "sentinels", "internal"),
    ),
}


def default_odcs_dir(data_dir: Path) -> Path:
    """Return canonical catalog ODCS output directory (outside ``data/processed/``)."""
    return Path(data_dir).resolve() / "enriched" / "companions" / "odcs"


def discover_registered_dataset_specs() -> dict[str, DatasetSpec]:
    """Collect declared :class:`DatasetSpec` entries from core and registered companion modules."""
    from companions import COMPANION_REGISTRY

    by_key: dict[str, DatasetSpec] = {}

    def _register(spec: DatasetSpec) -> None:
        if spec.physical_name:
            by_key.setdefault(spec.physical_name.lower(), spec)
        by_key.setdefault(spec.table_name.lower(), spec)

    for spec in CORE_DATASET_SPECS.values():
        _register(spec)

    for entry in COMPANION_REGISTRY:
        try:
            mod = importlib.import_module(entry.module)
        except Exception as exc:  # pragma: no cover - defensive against optional import errors
            logger.debug(f"Skipping DatasetSpec scan for {entry.module}: {exc}")
            continue
        specs_map = getattr(mod, "DATASET_SPECS", None)
        if isinstance(specs_map, Mapping):
            for spec in specs_map.values():
                if isinstance(spec, DatasetSpec):
                    _register(spec)
        elif isinstance(specs_map, Sequence):
            for spec in specs_map:
                if isinstance(spec, DatasetSpec):
                    _register(spec)
        single = getattr(mod, "DATASET_SPEC", None)
        if isinstance(single, DatasetSpec):
            _register(single)

    return by_key


def _discover_catalog_parquets(
    data_dir: Path,
    *,
    active_tiers: frozenset[str],
) -> list[tuple[Path, Path, str]]:
    """Return sorted ``(abs_path, rel_path, manifest_tier)`` for all contract-eligible Parquets.

    Strictly skips ``data/raw/**``, ``external/**/raw/**``, hidden paths, and ``*.tmp`` files.
    """
    base = Path(data_dir).resolve()
    found: list[tuple[Path, Path, str]] = []
    for bucket in _CATALOG_PARQUET_BUCKETS:
        bdir = base / bucket
        if not bdir.is_dir():
            continue
        for pq_path in sorted(bdir.rglob("*.parquet")):
            if not pq_path.is_file():
                continue
            rel = pq_path.relative_to(base)
            if any(part.startswith(".") for part in rel.parts) or pq_path.name.endswith(".tmp"):
                continue
            # Bucket 1 hard exclusion: raw upstream files NEVER receive ODCS contracts.
            if rel.parts[0] == "raw" or (bucket == "external" and "raw" in rel.parts[1:-1]):
                continue
            rel_tier = _classify_rel_tier(rel)
            if rel_tier not in active_tiers:
                continue
            found.append((pq_path, rel, rel_tier))
    return found


def _infer_entity_grain_from_receipt(pq_path: Path) -> EntityGrain:
    rec_path = receipt_path_for(pq_path)
    if rec_path.is_file():
        try:
            payload = json.loads(rec_path.read_text(encoding="utf-8"))
            grain = str(payload.get("entity_grain") or "")
            if grain in _VALID_ENTITY_GRAINS:
                return grain  # type: ignore[return-value]
        except (OSError, ValueError, TypeError):
            pass
    return "voter_aggregate"


def _resolve_spec_for_parquet(
    pq_path: Path,
    rel: Path,
    rel_tier: str,
    schema: pa.Schema,
    registered: Mapping[str, DatasetSpec],
    seen_dataset_ids: set[str],
) -> DatasetSpec:
    connector_tier: ConnectorTier = (
        "B" if rel_tier == "tier_b" else ("C" if rel_tier == "tier_c" else "A")
    )
    fallback_id = rel.as_posix().removesuffix(".parquet").replace("/", "__")
    schema_cols = set(schema.names)

    reg = registered.get(pq_path.name.lower()) or registered.get(pq_path.stem.lower())
    if reg is not None:
        pk = reg.primary_key if all(k in schema_cols for k in reg.primary_key) else ()
        ds_id = reg.dataset_id if reg.dataset_id not in seen_dataset_ids else fallback_id
        seen_dataset_ids.add(ds_id)
        return replace(
            reg,
            dataset_id=ds_id,
            tier=connector_tier,
            primary_key=pk,
            physical_name=pq_path.name,
        )

    origin: ContractOrigin = "publisher" if rel.parts[0] == "external" else "rule"
    stem_low = pq_path.stem.lower()
    visibility: ContractVisibility = (
        "internal" if any(tok in stem_low for tok in _INTERNAL_VISIBILITY_TOKENS) else "public"
    )
    grain = _infer_entity_grain_from_receipt(pq_path)
    ds_id = fallback_id
    seen_dataset_ids.add(ds_id)
    return DatasetSpec(
        dataset_id=ds_id,
        table_name=pq_path.stem,
        tier=connector_tier,
        origin=origin,
        entity_grain=grain,
        visibility=visibility,
        physical_name=pq_path.name,
        tags=(rel.parts[0], rel_tier),
    )


def emit_catalog_odcs_contracts(
    data_dir: Path,
    *,
    out_dir: Path | None = None,
    include_tiers: Collection[str] = ("core", "tier_a", "tier_b", "tier_c"),
) -> dict[str, Any]:
    """Emit deterministic ODCS v3.2.0 contracts + ``manifest.json`` for all catalog Parquets.

    Strictly skips ``data/raw/**`` and ``external/**/raw/**`` (Bucket 1). Calls
    :func:`assert_odcs_arrow_parity` on every emitted contract before finalizing ``manifest.json``.
    """
    base = Path(data_dir).resolve()
    target_out = default_odcs_dir(base) if out_dir is None else Path(out_dir).resolve()
    proc_dir = (base / "processed").resolve()
    if target_out == proc_dir or proc_dir in target_out.parents:
        raise ValueError(
            f"Catalog ODCS contracts must NOT write into data/processed/: {target_out}"
        )

    active_tiers = _normalize_manifest_tiers(include_tiers)
    registered = discover_registered_dataset_specs()
    discovered = _discover_catalog_parquets(base, active_tiers=active_tiers)

    seen_ids: set[str] = set()
    entries: list[dict[str, Any]] = []
    for pq_path, rel, rel_tier in discovered:
        schema = pq.read_schema(pq_path)
        meta = pq.read_metadata(pq_path)
        spec = _resolve_spec_for_parquet(pq_path, rel, rel_tier, schema, registered, seen_ids)
        contract = build_odcs_contract(schema, spec)
        assert_odcs_arrow_parity(pq_path, contract)

        contract_rel = rel.with_suffix(".odcs.json")
        contract_path = target_out / contract_rel
        write_odcs_contract(contract, contract_path)

        entries.append(
            {
                "arrow_parity_ok": True,
                "column_count": int(meta.num_columns),
                "contract_rel_path": contract_rel.as_posix(),
                "contract_sha256": file_sha256(contract_path),
                "dataset_id": spec.dataset_id,
                "entity_grain": spec.entity_grain,
                "manifest_tier": rel_tier,
                "origin": spec.origin,
                "parquet_rel_path": rel.as_posix(),
                "parquet_sha256": file_sha256(pq_path),
                "row_count": int(meta.num_rows),
                "table_name": spec.table_name,
                "tier": spec.tier,
                "visibility": spec.visibility,
            }
        )

    entries.sort(key=lambda e: str(e["parquet_rel_path"]))
    manifest: dict[str, Any] = {
        "apiVersion": ODCS_API_VERSION,
        "contract_count": len(entries),
        "contracts": entries,
        "include_tiers": sorted(active_tiers),
        "mappingProfile": DDK_ARROW_EXACT_PROFILE,
        "observerProfile": DDK_ARROW_OBSERVER_PROFILE,
    }
    manifest_path = target_out / "manifest.json"
    write_text_atomic(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        manifest_path,
        encoding="utf-8",
    )
    logger.success(
        f"Emitted {len(entries)} ODCS {ODCS_API_VERSION} contract(s) + manifest -> {manifest_path}"
    )
    return {
        "manifest": manifest,
        "manifest_path": manifest_path,
        "out_dir": target_out,
        "contract_count": len(entries),
    }


def verify_catalog_odcs_parity(
    data_dir: Path,
    *,
    odcs_dir: Path | None = None,
    include_tiers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Verify every catalog Parquet matches its emitted ODCS v3.2.0 contract with 100% parity."""
    base = Path(data_dir).resolve()
    target_odcs = default_odcs_dir(base) if odcs_dir is None else Path(odcs_dir).resolve()
    manifest_path = target_odcs / "manifest.json"
    if not manifest_path.is_file():
        return {
            "ok": False,
            "verified_count": 0,
            "expected_parquet_count": 0,
            "missing_contracts": ["manifest.json"],
            "stale_contracts": [],
            "raw_violations": [],
            "parity_errors": {"manifest.json": [f"Missing ODCS catalog manifest: {manifest_path}"]},
        }

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    tiers_to_check = (
        _normalize_manifest_tiers(include_tiers)
        if include_tiers is not None
        else _normalize_manifest_tiers(manifest.get("include_tiers") or VALID_MANIFEST_TIERS)
    )
    expected_parquets = {
        rel.as_posix(): pq_path
        for pq_path, rel, _rel_tier in _discover_catalog_parquets(base, active_tiers=tiers_to_check)
    }

    manifest_entries = manifest.get("contracts", [])
    by_rel: dict[str, Mapping[str, Any]] = {}
    raw_violations: list[str] = []
    for entry in manifest_entries:
        rel_str = str(entry.get("parquet_rel_path") or "")
        parts = Path(rel_str).parts
        if (parts and parts[0] == "raw") or (len(parts) >= 3 and "raw" in parts[1:-1]):
            raw_violations.append(rel_str)
        by_rel[rel_str] = entry

    missing_contracts = sorted(set(expected_parquets) - set(by_rel))
    stale_contracts = sorted(set(by_rel) - set(expected_parquets))
    parity_errors: dict[str, list[str]] = {}
    verified_count = 0

    for rel_str in sorted(set(expected_parquets) & set(by_rel)):
        pq_path = expected_parquets[rel_str]
        entry = by_rel[rel_str]
        c_rel = str(entry.get("contract_rel_path") or "")
        c_path = target_odcs / c_rel
        if not c_path.is_file():
            parity_errors[rel_str] = [f"Missing ODCS contract JSON file: {c_rel}"]
            continue
        try:
            contract = json.loads(c_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            parity_errors[rel_str] = [f"Malformed ODCS JSON ({exc})"]
            continue
        errs = verify_odcs_arrow_parity(pq_path, contract)
        if errs:
            parity_errors[rel_str] = errs
        else:
            verified_count += 1

    ok = (
        not missing_contracts
        and not stale_contracts
        and not raw_violations
        and not parity_errors
        and verified_count == len(expected_parquets)
    )
    return {
        "ok": ok,
        "verified_count": verified_count,
        "expected_parquet_count": len(expected_parquets),
        "missing_contracts": missing_contracts,
        "stale_contracts": stale_contracts,
        "raw_violations": raw_violations,
        "parity_errors": parity_errors,
    }


def assert_catalog_odcs_parity(
    data_dir: Path,
    *,
    odcs_dir: Path | None = None,
    include_tiers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Fail closed if catalog ODCS contracts drift from on-disk Parquet schemas."""
    report = verify_catalog_odcs_parity(
        data_dir,
        odcs_dir=odcs_dir,
        include_tiers=include_tiers,
    )
    if not report["ok"]:
        details: list[str] = []
        if report["raw_violations"]:
            details.append(f"raw_violations={report['raw_violations'][:5]}")
        if report["missing_contracts"]:
            details.append(f"missing_contracts={report['missing_contracts'][:5]}")
        if report["stale_contracts"]:
            details.append(f"stale_contracts={report['stale_contracts'][:5]}")
        if report["parity_errors"]:
            sample = list(report["parity_errors"].items())[:5]
            details.append(f"parity_errors={sample}")
        raise ValueError("Catalog ODCS Arrow parity failure: " + "; ".join(details))
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            f"Emit or verify full-catalog ODCS {ODCS_API_VERSION} DataContracts with exact "
            "Arrow schema parity (skipping data/raw/**)."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Root EAVS data directory (default: resolve_data_dir()).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Output directory for *.odcs.json contracts and manifest.json.",
    )
    parser.add_argument(
        "--tiers",
        nargs="+",
        choices=sorted(VALID_MANIFEST_TIERS),
        default=None,
        help=(
            "Manifest tiers to include (default: all 4 tiers when emitting; "
            "manifest include_tiers when --verify-only)."
        ),
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Verify existing emitted contracts against on-disk Parquets without rewriting.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    base = (resolve_data_dir() if args.data_dir is None else Path(args.data_dir)).resolve()
    if args.verify_only:
        report = assert_catalog_odcs_parity(
            base,
            odcs_dir=args.out_dir,
            include_tiers=args.tiers,
        )
        logger.success(
            f"Verified {report['verified_count']} ODCS {ODCS_API_VERSION} contract(s) with 100% "
            "Arrow parity."
        )
        return
    emit_tiers = args.tiers if args.tiers is not None else sorted(VALID_MANIFEST_TIERS)
    emit_catalog_odcs_contracts(
        base,
        out_dir=args.out_dir,
        include_tiers=emit_tiers,
    )


if __name__ == "__main__":
    main()
